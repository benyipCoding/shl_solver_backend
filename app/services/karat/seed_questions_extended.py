"""Extended Karat bilingual (EN + ZH) seed question sets for 4 additional IT tracks:
- data (Data Analytics & Data Engineering: real SQL + Python ETL)
- devops (DevOps / SRE / Cloud Infrastructure)
- qa (QA Automation / SDET)
- ml_ai (AI / Machine Learning Engineering)
"""
from __future__ import annotations

ECOMMERCE_SQL_SETUP_BASE = """
CREATE TABLE users (
    user_id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    region TEXT NOT NULL,
    signup_date TEXT NOT NULL
);
CREATE TABLE orders (
    order_id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL,
    category TEXT NOT NULL,
    amount REAL NOT NULL,
    status TEXT NOT NULL,
    order_date TEXT NOT NULL
);
CREATE TABLE refunds (
    refund_id INTEGER PRIMARY KEY,
    order_id INTEGER NOT NULL,
    refund_amount REAL NOT NULL
);
INSERT INTO users VALUES
    (1, 'Alice', 'NA', '2026-01-02'),
    (2, 'Bob', 'NA', '2026-01-05'),
    (3, 'Cara', 'NA', '2026-01-10'),
    (4, 'Dan', 'EU', '2026-01-03'),
    (5, 'Eva', 'EU', '2026-01-08'),
    (6, 'Finn', 'EU', '2026-02-01');
INSERT INTO orders VALUES
    (101, 1, 'Electronics', 200.0, 'completed', '2026-01-03'),
    (102, 1, 'Books', 50.0, 'completed', '2026-01-20'),
    (103, 2, 'Electronics', 180.0, 'completed', '2026-01-06'),
    (104, 2, 'Books', 120.0, 'cancelled', '2026-01-10'),
    (105, 3, 'Electronics', 300.0, 'completed', '2026-01-12'),
    (106, 4, 'Home', 150.0, 'completed', '2026-01-04'),
    (107, 4, 'Books', 40.0, 'completed', '2026-02-15'),
    (108, 5, 'Home', 220.0, 'completed', '2026-01-09'),
    (109, 5, 'Electronics', 100.0, 'completed', '2026-01-25'),
    (110, 6, 'Books', 60.0, 'completed', '2026-02-02');
INSERT INTO refunds VALUES
    (1, 101, 20.0),
    (2, 108, 20.0);
"""

ECOMMERCE_SQL_SETUP_EDGE = """
CREATE TABLE users (
    user_id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    region TEXT NOT NULL,
    signup_date TEXT NOT NULL
);
CREATE TABLE orders (
    order_id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL,
    category TEXT NOT NULL,
    amount REAL NOT NULL,
    status TEXT NOT NULL,
    order_date TEXT NOT NULL
);
CREATE TABLE refunds (
    refund_id INTEGER PRIMARY KEY,
    order_id INTEGER NOT NULL,
    refund_amount REAL NOT NULL
);
INSERT INTO users VALUES
    (1, 'Mia', 'APAC', '2026-01-01'),
    (2, 'Leo', 'APAC', '2026-01-02'),
    (3, 'Nora', 'APAC', '2026-01-03');
INSERT INTO orders VALUES
    (201, 1, 'Books', 100.0, 'completed', '2026-01-02'),
    (202, 1, 'Books', 50.0, 'completed', '2026-01-15'),
    (203, 2, 'Books', 150.0, 'completed', '2026-01-03'),
    (204, 3, 'Games', 80.0, 'cancelled', '2026-01-04');
INSERT INTO refunds VALUES
    (10, 201, 10.0),
    (11, 201, 15.0);
"""


EXTENDED_SEED_QUESTION_SETS: list[dict] = [
    # =========================================================================
    # DATA 1 (Mid - SQL): E-Commerce Revenue & Cohort Retention SQL Analytics
    # =========================================================================
    {
        "slug": "data-ecommerce-sql-mid",
        "title": "E-Commerce Net Revenue & Cohort Retention SQL Analytics",
        "domain": "data",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "E-Commerce Net Revenue & Cohort Retention SQL Analytics",
            "title_zh": "电商净营收、大客户排名与留存漏斗 SQL 实战",
            "domain": "data",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Write production SQL queries over users, orders, and refunds tables covering aggregations, window functions, and 30-day repeat purchase cohorts.",
            "summary_zh": "基于预置的电商业务表（users、orders、refunds）编写真实可执行 SQL，考察多表聚合、窗口排名与 30 天复购留存分析。",
            "supported_languages": ["sql"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "A/B Testing Sample Ratio Mismatch & Metric Guardrails",
                    "topic_zh": "A/B 实验分流偏差（SRM）与护栏指标设计",
                    "prompt_en": "An e-commerce checkout experiment is configured for a 50/50 user split, yet after 7 days the treatment bucket has 52.3% of users while conversion jumped +4%. Why should you pause shipping immediately, how do you diagnose Sample Ratio Mismatch, and what guardrail metrics should accompany conversion?",
                    "prompt_zh": "一次电商结账页 A/B 实验配置为 50/50 分流，跑了 7 天后实验组占了 52.3% 的流量且转化率提升 4%。为什么不应该立刻全量上线？你会如何排查分流偏差（SRM），又会配哪些护栏指标？",
                    "key_points": [
                        "SRM invalidates causal inference (selection/logging/crash bias)",
                        "Run chi-square goodness-of-fit test and slice traffic by platform/app version/bot filter",
                        "Guardrail metrics: refund rate, page latency, checkout error rate, AOV",
                    ],
                    "follow_ups": ["What is peeking bias if product managers check p-values daily?"],
                },
                {
                    "id": "dq_2",
                    "topic": "SQL Query Performance & Star Schema Design",
                    "topic_zh": "大表 SQL 查询优化与星型模型设计",
                    "prompt_en": "An analytics query joins a 1-billion-row orders fact table with a refunds table and filters on `DATE(order_date) = '2026-01-15'`. Why does wrapping an indexed column in a function break index usage, and how would you rewrite the predicate and partition the table?",
                    "prompt_zh": "一条报表查询关联了 10 亿行的订单事实表和退款表，并用 `DATE(order_date) = '2026-01-15'` 过滤。为什么在索引列上套函数会导致索引失效？你会怎么改写条件并做分区裁剪？",
                    "key_points": [
                        "Non-sargable predicate prevents B-Tree index seek / partition pruning",
                        "Rewrite as half-open range: order_date >= '2026-01-15' AND order_date < '2026-01-16'",
                        "Pre-aggregate refunds per order_id before joining to avoid fan-out double counting",
                    ],
                    "follow_ups": ["What happens if one order has multiple partial refunds and you directly LEFT JOIN orders to refunds before SUM(amount)?"],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Net Revenue by Category (Avoid Refund Fan-Out)",
                    "title_zh": "Part 1：按品类统计净营收（警惕多笔退款放大）",
                    "prompt_markdown_en": """### Database Schema (SQLite)
- `users(user_id, name, region, signup_date)`
- `orders(order_id, user_id, category, amount, status, order_date)`
- `refunds(refund_id, order_id, refund_amount)`

### Problem Statement
Write a SQL query that computes **net revenue** per product `category` for **`completed`** orders only (`status = 'completed'`), subtracting any associated refunds.

### Crucial Rules
- **Fan-Out Trap**: A single order may have **0, 1, or multiple** partial rows in `refunds`! Directly joining `orders` to `refunds` without pre-aggregating refunds per `order_id` will double-count `orders.amount`.
- Exclude `cancelled` orders completely.
- Round `net_revenue` to **2 decimal places** (`ROUND(..., 2)`).
- Return columns `(category, net_revenue)` ordered by `net_revenue DESC, category ASC`.""",
                    "prompt_markdown_zh": """### 预置数据库表结构（SQLite）
- `users(user_id, name, region, signup_date)`
- `orders(order_id, user_id, category, amount, status, order_date)`
- `refunds(refund_id, order_id, refund_amount)`

### 题目要求
编写一条 SQL 查询，按商品类目 `category` 统计所有**已完成订单**（`status = 'completed'`）的**净营收（`net_revenue`）**（即订单金额减去关联退款金额）。

### 关键约束（小心陷阱！）
- **多笔退款膨胀陷阱**：同一笔 `order_id` 在 `refunds` 表中可能有 **0 条、1 条或多条**部分退款记录！直接 `LEFT JOIN refunds` 后 `SUM(orders.amount)` 会导致订单金额被重复加倍，请先按 `order_id` 聚合退款再关联。
- 排除 `cancelled` 等非完成状态的订单。
- `net_revenue` 四舍五入保留 **2 位小数**（`ROUND(..., 2)`）。
- 输出两列 `(category, net_revenue)`，按 `net_revenue DESC, category ASC` 排序。""",
                    "glossary_en": {
                        "fan-out join": "Joining a one-to-many child table before aggregating parent metrics, causing duplicate parent rows.",
                        "COALESCE": "SQL function returning the first non-NULL expression (e.g., turning NULL refund sums into 0).",
                    },
                    "glossary_zh": {
                        "多对一放大 (fan-out)": "主表直接关联一对多子表导致主表金额被重复累加的经典 SQL 陷阱。",
                        "COALESCE": "将 NULL 值安全替换为 0 的标准 SQL 函数。",
                    },
                    "reading_traps": [
                        "Pre-aggregate refunds by order_id in a CTE/subquery to prevent fan-out double counting",
                        "Filter status = 'completed'",
                        "Use COALESCE(refund_total, 0) so orders without refunds don't become NULL",
                    ],
                    "entry_function": {"sql": "query"},
                    "sql_setup_sql": ECOMMERCE_SQL_SETUP_BASE,
                    "starter_code": {
                        "sql": """-- Write your SQLite query below and click Run Code to preview results!
SELECT
    category,
    ROUND(SUM(amount), 2) AS net_revenue
FROM orders
WHERE status = 'completed'
GROUP BY category
ORDER BY net_revenue DESC, category ASC;
"""
                    },
                    "reference_solution": {
                        "sql": """WITH order_refunds AS (
    SELECT order_id, SUM(refund_amount) AS total_refund
    FROM refunds
    GROUP BY order_id
)
SELECT
    o.category,
    ROUND(SUM(o.amount - COALESCE(r.total_refund, 0)), 2) AS net_revenue
FROM orders o
LEFT JOIN order_refunds r ON o.order_id = r.order_id
WHERE o.status = 'completed'
GROUP BY o.category
ORDER BY net_revenue DESC, o.category ASC;
"""
                    },
                    "visible_tests": [
                        {
                            "name": "base_ecommerce_net_revenue",
                            "mode": "sql",
                            "expected": [["Electronics", 760.0], ["Home", 350.0], ["Books", 150.0]],
                        }
                    ],
                    "hidden_tests": [
                        {
                            "name": "multiple_partial_refunds_no_fanout",
                            "mode": "sql",
                            "sql_setup_sql": ECOMMERCE_SQL_SETUP_EDGE,
                            "expected": [["Books", 275.0]],
                        }
                    ],
                    "expected_complexity": {"time": "O(O + R)", "space": "O(R)"},
                    "hint_ladder": [
                        "First build a CTE `order_refunds` aggregating `SUM(refund_amount)` grouped by `order_id`.",
                        "LEFT JOIN `orders` with `order_refunds` and use `COALESCE(total_refund, 0)`.",
                    ],
                    "hint_ladder_zh": [
                        "先写一个 CTE 按 `order_id` 汇总 `refunds` 表的总退款，避免直接关联造成主表行翻倍。",
                        "再用 `orders LEFT JOIN order_refunds`，并用 `COALESCE(total_refund, 0)` 处理无退款订单。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Top-2 Customers per Region (Window Functions)",
                    "title_zh": "Part 2：各区域净消费 Top 2 客户（窗口函数）",
                    "prompt_markdown_en": """### Problem Statement
Marketing wants the **top 2 highest-spending customers in each `region`** based on net spend (`completed` orders minus pre-aggregated refunds).

Return columns `(region, name, net_spend, rnk)`:
- Rank users within each `region` using `ROW_NUMBER()` ordered by `net_spend DESC, user_id ASC` (deterministic tie-break!).
- Include only users with at least one `completed` order and `rnk <= 2`.
- Round `net_spend` to 2 decimals.
- Final output ordered by `region ASC, rnk ASC`.""",
                    "prompt_markdown_zh": """### 题目要求
市场团队希望按区域 `region` 找出**每个区域净消费排名前 2 的客户**（同样仅计入 `completed` 订单并扣除退款）。

请返回四列 `(region, name, net_spend, rnk)`：
- 在每个 `region` 分区内使用 `ROW_NUMBER()` 排名，排序规则为 `net_spend DESC, user_id ASC`（保证平局时按 `user_id` 升序稳定排序）。
- 仅包含至少有 1 笔已完成订单且 `rnk <= 2` 的用户。
- `net_spend` 保留 2 位小数；最终结果按 `region ASC, rnk ASC` 排序。""",
                    "glossary_en": {
                        "window function": "Analytic SQL function (ROW_NUMBER/RANK/DENSE_RANK) computed across a PARTITION BY group without collapsing rows.",
                    },
                    "glossary_zh": {
                        "窗口函数 (Window Function)": "按 PARTITION BY 分组排序打标而不折叠明细行的 SQL 分析函数。",
                    },
                    "reading_traps": [
                        "Use ROW_NUMBER() with deterministic tie-break user_id ASC",
                        "Still pre-aggregate refunds per order_id before summing user spend",
                    ],
                    "entry_function": {"sql": "query"},
                    "sql_setup_sql": ECOMMERCE_SQL_SETUP_BASE,
                    "starter_code": {
                        "sql": """-- Return columns: region, name, net_spend, rnk
"""
                    },
                    "reference_solution": {
                        "sql": """WITH order_refunds AS (
    SELECT order_id, SUM(refund_amount) AS total_refund
    FROM refunds
    GROUP BY order_id
),
user_spend AS (
    SELECT
        u.user_id,
        u.region,
        u.name,
        ROUND(SUM(o.amount - COALESCE(r.total_refund, 0)), 2) AS net_spend
    FROM users u
    JOIN orders o ON u.user_id = o.user_id AND o.status = 'completed'
    LEFT JOIN order_refunds r ON o.order_id = r.order_id
    GROUP BY u.user_id, u.region, u.name
),
ranked AS (
    SELECT
        region,
        name,
        net_spend,
        ROW_NUMBER() OVER (PARTITION BY region ORDER BY net_spend DESC, user_id ASC) AS rnk
    FROM user_spend
)
SELECT region, name, net_spend, rnk
FROM ranked
WHERE rnk <= 2
ORDER BY region ASC, rnk ASC;
"""
                    },
                    "visible_tests": [
                        {
                            "name": "top2_per_region_base",
                            "mode": "sql",
                            "expected": [
                                ["EU", "Eva", 300.0, 1],
                                ["EU", "Dan", 190.0, 2],
                                ["NA", "Cara", 300.0, 1],
                                ["NA", "Alice", 230.0, 2],
                            ],
                        }
                    ],
                    "hidden_tests": [
                        {
                            "name": "tie_break_by_user_id",
                            "mode": "sql",
                            "sql_setup_sql": ECOMMERCE_SQL_SETUP_EDGE,
                            "expected": [
                                ["APAC", "Leo", 150.0, 1],
                                ["APAC", "Mia", 125.0, 2],
                            ],
                        }
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Compute each user's net spend in one CTE, then apply `ROW_NUMBER() OVER (PARTITION BY region ORDER BY net_spend DESC, user_id ASC)` in a second CTE.",
                    ],
                    "hint_ladder_zh": [
                        "先用一个 CTE 算出每个用户的净消费，再在外层 CTE 套 `ROW_NUMBER() OVER (PARTITION BY region ORDER BY net_spend DESC, user_id ASC)`，最后筛选 `rnk <= 2`。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: 30-Day Repeat Purchase Cohort Rate",
                    "title_zh": "Part 3：按首单月份统计 30 天复购留存率",
                    "prompt_markdown_en": """### Problem Statement
Growth wants to measure **30-day repeat purchase rate** grouped by each user's **first completed order month** (`cohort_month`, format `'YYYY-MM'`).

A user counts as a **repeat buyer** if they place **another** `completed` order (`order_id != first_order_id`) within **1 to 30 days** after their `first_order_date` (inclusive: `julianday(o.order_date) - julianday(first_date) BETWEEN 0 AND 30` with a different `order_id`).

Return `(cohort_month, cohort_size, repeat_users, repeat_rate)` ordered by `cohort_month ASC`:
- `repeat_rate` = `ROUND(100.0 * repeat_users / cohort_size, 2)` (percentage 0–100).""",
                    "prompt_markdown_zh": """### 题目要求
增长团队希望按用户的**首笔完成订单所在月份**（`cohort_month`，格式 `'YYYY-MM'`）统计 **30 天复购率**。

若某用户在首笔完成订单之后的 **0 到 30 天内**（含当天与第 30 天，且 `order_id` 不同于首单）又下了至少一笔 `completed` 订单，则计为复购用户（SQLite 可用 `julianday(o.order_date) - julianday(first_date) BETWEEN 0 AND 30`）。

返回四列 `(cohort_month, cohort_size, repeat_users, repeat_rate)`，按 `cohort_month ASC` 排序：
- `repeat_rate` 为百分比数值：`ROUND(100.0 * repeat_users / cohort_size, 2)`。""",
                    "glossary_en": {
                        "cohort retention": "Grouping users by their acquisition/first-action period and tracking repeat activity in a fixed follow-up window.",
                    },
                    "glossary_zh": {
                        "同期群留存 (Cohort)": "按用户首次转化时间（如首单月份）分组，追踪其在固定后续窗口内的复购比例。",
                    },
                    "reading_traps": [
                        "Use floating-point 100.0 * repeat_users / cohort_size to avoid SQLite integer division returning 0",
                        "Match a DIFFERENT order_id so the first order does not count as its own repeat",
                    ],
                    "entry_function": {"sql": "query"},
                    "sql_setup_sql": ECOMMERCE_SQL_SETUP_BASE,
                    "starter_code": {
                        "sql": """-- Return columns: cohort_month, cohort_size, repeat_users, repeat_rate
"""
                    },
                    "reference_solution": {
                        "sql": """WITH completed AS (
    SELECT order_id, user_id, order_date
    FROM orders
    WHERE status = 'completed'
),
first_order AS (
    SELECT
        user_id,
        order_id AS first_order_id,
        order_date AS first_date,
        SUBSTR(order_date, 1, 7) AS cohort_month
    FROM (
        SELECT
            user_id,
            order_id,
            order_date,
            ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY order_date ASC, order_id ASC) AS rn
        FROM completed
    )
    WHERE rn = 1
),
repeat_flags AS (
    SELECT
        f.user_id,
        f.cohort_month,
        CASE WHEN EXISTS (
            SELECT 1 FROM completed c
            WHERE c.user_id = f.user_id
              AND c.order_id != f.first_order_id
              AND (julianday(c.order_date) - julianday(f.first_date)) BETWEEN 0 AND 30
        ) THEN 1 ELSE 0 END AS is_repeat
    FROM first_order f
)
SELECT
    cohort_month,
    COUNT(*) AS cohort_size,
    SUM(is_repeat) AS repeat_users,
    ROUND(100.0 * SUM(is_repeat) / COUNT(*), 2) AS repeat_rate
FROM repeat_flags
GROUP BY cohort_month
ORDER BY cohort_month ASC;
"""
                    },
                    "visible_tests": [
                        {
                            "name": "cohort_30d_repeat_base",
                            "mode": "sql",
                            "expected": [["2026-01", 5, 2, 40.0], ["2026-02", 1, 0, 0.0]],
                        }
                    ],
                    "hidden_tests": [
                        {
                            "name": "cohort_30d_repeat_edge",
                            "mode": "sql",
                            "sql_setup_sql": ECOMMERCE_SQL_SETUP_EDGE,
                            "expected": [["2026-01", 2, 1, 50.0]],
                        }
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Find each user's first completed order using `ROW_NUMBER()` ordered by `order_date, order_id`.",
                        "Use `EXISTS` (or `LEFT JOIN` + `COUNT(DISTINCT)`) checking `c.order_id != f.first_order_id` and `julianday` diff `BETWEEN 0 AND 30`.",
                    ],
                    "hint_ladder_zh": [
                        "先用 `ROW_NUMBER()` 找出每位用户的首笔完成订单和 `SUBSTR(order_date, 1, 7)` 所属月份。",
                        "再用 `EXISTS` 判断是否存在另一笔在 0~30 天内的完成订单，注意乘以 `100.0` 避免整数除法归零。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # DATA 2 (Mid - Python): Clickstream ETL, Sessionization & Funnel Aggregator
    # =========================================================================
    {
        "slug": "data-etl-pipeline-mid",
        "title": "Clickstream Cleaning, Sessionization & Funnel ETL",
        "domain": "data",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Clickstream Cleaning, Sessionization & Funnel ETL",
            "title_zh": "埋点事件清洗、用户会话切分与转化漏斗 ETL",
            "domain": "data",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Build a clean Python data pipeline to deduplicate noisy events, compute 30-minute inactivity sessions, and measure ordered funnel conversion.",
            "summary_zh": "用 Python 实现端到端数据管道：去重异常埋点、按 30 分钟静默超时切分用户会话，并计算严格有序的多步漏斗转化率。",
            "supported_languages": ["python"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Idempotent ETL Backfills & Late-Arriving Events",
                    "topic_zh": "ETL 幂等重跑与迟到数据（Late-Arriving Data）处理",
                    "prompt_en": "Mobile devices often flush offline analytics events 6 hours late. How do you design an hourly Airflow/Spark ETL job so re-running a failed partition never duplicates rows, and late-arriving events are still accurately folded into daily metrics?",
                    "prompt_zh": "移动端离线埋点经常延迟 6 小时才上报。你会如何设计按小时调度的 ETL 任务，确保失败重跑分区不会产生重复数据，同时又能准确把迟到数据合并进天级指标？",
                    "key_points": [
                        "Event-time vs processing-time partitioning and watermark lookback window",
                        "Idempotent overwrite partition (INSERT OVERWRITE / MERGE by event_id)",
                        "Deduplication key on (event_id) before aggregation",
                    ],
                    "follow_ups": ["What is data skew in Spark joins and how does salting mitigate it?"],
                },
                {
                    "id": "dq_2",
                    "topic": "Data Quality Checks & Pipeline Observability",
                    "topic_zh": "数仓数据质量监控（DQ）与异常阻断",
                    "prompt_en": "Revenue suddenly dropped 35% on the executive dashboard Monday morning. Walk through how you distinguish a real business drop from an upstream schema change or ETL bug, and what automated data quality checks you would embed.",
                    "prompt_zh": "周一早高峰高管看板显示营收骤降 35%。你会怎么快速区分是真实业务下滑还是上游字段变更/ETL 故障？平时应在管道里埋哪些自动化数据质量校验？",
                    "key_points": [
                        "Check freshness, row-count anomaly, null rate, schema drift, and duplicate ratio",
                        "Compare raw staging vs curated mart counts and slice by platform/region",
                        "Circuit-breaker pattern (quarantine bad partition before publishing)",
                    ],
                    "follow_ups": ["Where do you put dbt tests or Great Expectations checks in a medallion architecture?"],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Deduplicate & Clean Raw Event Stream",
                    "title_zh": "Part 1：埋点日志去重与脏数据清洗",
                    "prompt_markdown_en": """### Problem Statement
Given raw event dicts `events` with keys `event_id`, `user_id`, `event_type`, and `ts` (integer Unix seconds), write `clean_events(events)`:
- Drop malformed events where `event_id`, `user_id`, or `event_type` is empty/None, OR `ts` is not a non-negative integer.
- Deduplicate by `event_id`: if the same `event_id` arrives multiple times, keep the **earliest** valid occurrence in the input list.
- Return the cleaned events sorted by `(ts ASC, event_id ASC)`.""",
                    "prompt_markdown_zh": """### 题目要求
给定原始埋点字典列表 `events`（包含键 `event_id`、`user_id`、`event_type`、`ts` 秒级时间戳），实现 `clean_events(events)`：
- 过滤脏数据：凡是 `event_id`、`user_id`、`event_type` 为空/None，或 `ts` 不是非负整数（注意排除 bool）的记录一律丢弃。
- 按 `event_id` 去重：同一 `event_id` 重复上报时，保留输入中**首次出现**的有效记录。
- 返回按 `(ts 升序, event_id 升序)` 排序后的干净列表。""",
                    "glossary_en": {"deduplication": "Eliminating repeated event IDs caused by client retries."},
                    "glossary_zh": {"事件去重": "消除因客户端弱网重试导致的重复 event_id 记录。"},
                    "reading_traps": ["In Python isinstance(True, int) is True—exclude booleans for ts", "Sort deterministically by (ts, event_id)"],
                    "entry_function": {"python": "clean_events"},
                    "starter_code": {"python": "def clean_events(events: list[dict]) -> list[dict]:\n    pass\n"},
                    "reference_solution": {
                        "python": """def clean_events(events: list[dict]) -> list[dict]:
    seen = set()
    cleaned = []
    for ev in events:
        eid = ev.get("event_id")
        uid = ev.get("user_id")
        etype = ev.get("event_type")
        ts = ev.get("ts")
        if not eid or not uid or not etype:
            continue
        if isinstance(ts, bool) or not isinstance(ts, int) or ts < 0:
            continue
        if eid in seen:
            continue
        seen.add(eid)
        cleaned.append({"event_id": eid, "user_id": uid, "event_type": etype, "ts": ts})
    cleaned.sort(key=lambda x: (x["ts"], x["event_id"]))
    return cleaned
"""
                    },
                    "visible_tests": [
                        {
                            "name": "dedup_and_filter_malformed",
                            "args": [[
                                {"event_id": "e2", "user_id": "u1", "event_type": "view", "ts": 200},
                                {"event_id": "e1", "user_id": "u1", "event_type": "view", "ts": 100},
                                {"event_id": "e1", "user_id": "u1", "event_type": "buy", "ts": 150},
                                {"event_id": "e3", "user_id": "", "event_type": "view", "ts": 50},
                                {"event_id": "e4", "user_id": "u2", "event_type": "view", "ts": -5},
                            ]],
                            "expected": [
                                {"event_id": "e1", "user_id": "u1", "event_type": "view", "ts": 100},
                                {"event_id": "e2", "user_id": "u1", "event_type": "view", "ts": 200},
                            ],
                        }
                    ],
                    "hidden_tests": [
                        {
                            "name": "rejects_bool_timestamp",
                            "args": [[{"event_id": "e1", "user_id": "u1", "event_type": "view", "ts": True}]],
                            "expected": [],
                        }
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": ["Track seen `event_id`s in a set and remember `isinstance(True, int)` is True in Python."],
                    "hint_ladder_zh": ["用集合记录已见 `event_id`，并注意 Python 里 `isinstance(True, int)` 为 True 需额外排除。"],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Inactivity-Based User Sessionization",
                    "title_zh": "Part 2：基于静默超时的用户会话切分",
                    "prompt_markdown_en": """### Problem Statement
Given cleaned events `events` (`{user_id, ts, event_type}`) and `timeout_sec`, write `sessionize_events(events, timeout_sec)`:
- Group events per `user_id`, sorted by `ts ASC`.
- A new session starts for a user whenever the gap from their **previous event** strictly exceeds `timeout_sec` (`ts - prev_ts > timeout_sec`).
- Return a dict mapping each `user_id` to a list of session summaries `{"start": first_ts, "end": last_ts, "count": num_events}`.""",
                    "prompt_markdown_zh": """### 题目要求
给定已清洗的事件列表 `events` 和超时阈值 `timeout_sec`，实现 `sessionize_events(events, timeout_sec)`：
- 按 `user_id` 分组并按 `ts` 升序排列。
- 当同一用户相邻两条事件的时间差**严格大于 `timeout_sec`**（`ts - prev_ts > timeout_sec`）时，开启新会话。
- 返回字典：键为 `user_id`，值为会话列表，每个会话为 `{"start": 首事件时间, "end": 末事件时间, "count": 事件数}`。""",
                    "glossary_en": {"sessionization": "Splitting a continuous user event stream into discrete activity sessions using an inactivity gap."},
                    "glossary_zh": {"会话切分 (Sessionization)": "利用静默间隔将连续点击流切分为独立的访问会话。"},
                    "reading_traps": ["Gap equal to timeout_sec stays in the SAME session (strict > starts a new session)"],
                    "entry_function": {"python": "sessionize_events"},
                    "starter_code": {"python": "def sessionize_events(events: list[dict], timeout_sec: int) -> dict[str, list[dict]]:\n    pass\n"},
                    "reference_solution": {
                        "python": """def sessionize_events(events: list[dict], timeout_sec: int) -> dict[str, list[dict]]:
    by_user: dict[str, list[int]] = {}
    for ev in events:
        by_user.setdefault(ev["user_id"], []).append(ev["ts"])
    out: dict[str, list[dict]] = {}
    for uid, timestamps in by_user.items():
        timestamps.sort()
        sessions = []
        for ts in timestamps:
            if not sessions or ts - sessions[-1]["end"] > timeout_sec:
                sessions.append({"start": ts, "end": ts, "count": 1})
            else:
                sessions[-1]["end"] = ts
                sessions[-1]["count"] += 1
        out[uid] = sessions
    return out
"""
                    },
                    "visible_tests": [
                        {
                            "name": "exact_timeout_stays_in_same_session",
                            "args": [[
                                {"user_id": "u1", "ts": 100, "event_type": "a"},
                                {"user_id": "u1", "ts": 130, "event_type": "b"},
                                {"user_id": "u1", "ts": 161, "event_type": "c"},
                            ], 30],
                            "expected": {"u1": [{"start": 100, "end": 130, "count": 2}, {"start": 161, "end": 161, "count": 1}]},
                        }
                    ],
                    "hidden_tests": [
                        {"name": "unsorted_multi_user", "args": [[{"user_id": "u2", "ts": 500, "event_type": "x"}, {"user_id": "u2", "ts": 100, "event_type": "y"}], 100], "expected": {"u2": [{"start": 100, "end": 100, "count": 1}, {"start": 500, "end": 500, "count": 1}]}},
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": ["Sort each user's timestamps and compare `ts - sessions[-1]['end'] > timeout_sec`."],
                    "hint_ladder_zh": ["把每个用户的时间戳排序后顺序扫描，比较 `ts - sessions[-1]['end'] > timeout_sec` 决定续接或开新会话。"],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Strict Ordered Conversion Funnel",
                    "title_zh": "Part 3：严格有序多步转化漏斗计算",
                    "prompt_markdown_en": """### Problem Statement
Given `events` (`{user_id, ts, event_type}`) and ordered funnel `steps` (e.g. `["view", "cart", "checkout"]`), write `compute_funnel(events, steps)` returning a list of unique user counts reaching each step `i` **in strict chronological order** (a user reaches step `i` only after already reaching step `i - 1` at a timestamp `<=` current step's timestamp; unrelated events in between are ignored).""",
                    "prompt_markdown_zh": """### 题目要求
给定事件列表 `events` 和有序漏斗步骤 `steps`（例如 `["view", "cart", "checkout"]`），实现 `compute_funnel(events, steps)`，返回到达每一步的去重用户数列表：用户必须按时间先后顺序依次触发前面所有步骤才算进入下一步（中间夹杂的无关事件忽略不计）。""",
                    "glossary_en": {"ordered funnel": "Users advance to step k only after completing steps 0..k-1 chronologically."},
                    "glossary_zh": {"有序漏斗": "用户必须按时间顺序走完前序步骤，才能计入后续步骤的转化人数。"},
                    "reading_traps": ["Ignore step k if user has not yet hit step k-1", "Count each user at most once per step"],
                    "entry_function": {"python": "compute_funnel"},
                    "starter_code": {"python": "def compute_funnel(events: list[dict], steps: list[str]) -> list[int]:\n    pass\n"},
                    "reference_solution": {
                        "python": """def compute_funnel(events: list[dict], steps: list[str]) -> list[int]:
    if not steps:
        return []
    by_user: dict[str, list[tuple[int, str]]] = {}
    for ev in events:
        by_user.setdefault(ev["user_id"], []).append((ev["ts"], ev["event_type"]))
    counts = [0] * len(steps)
    for uid, evs in by_user.items():
        evs.sort(key=lambda x: x[0])
        stage = 0
        for _, etype in evs:
            if stage < len(steps) and etype == steps[stage]:
                counts[stage] += 1
                stage += 1
    return counts
"""
                    },
                    "visible_tests": [
                        {
                            "name": "out_of_order_user_does_not_advance",
                            "args": [[
                                {"user_id": "u1", "ts": 1, "event_type": "view"},
                                {"user_id": "u1", "ts": 2, "event_type": "noise"},
                                {"user_id": "u1", "ts": 3, "event_type": "cart"},
                                {"user_id": "u1", "ts": 4, "event_type": "checkout"},
                                {"user_id": "u2", "ts": 1, "event_type": "cart"},
                                {"user_id": "u2", "ts": 2, "event_type": "view"},
                            ], ["view", "cart", "checkout"]],
                            "expected": [2, 1, 1],
                        }
                    ],
                    "hidden_tests": [
                        {"name": "empty_steps", "args": [[{"user_id": "u1", "ts": 1, "event_type": "view"}], []], "expected": []},
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": ["Maintain a `stage` pointer starting at 0 per user as you scan their time-sorted events."],
                    "hint_ladder_zh": ["按用户排序事件后维护一个从 0 开始的 `stage` 指针，命中 `steps[stage]` 就计数并推进 `stage += 1`。"],
                },
            ],
        },
    },

    # =========================================================================
    # DEVOPS 1 (Mid): Production Log Triage & Alert Storm Deduplicator
    # =========================================================================
    {
        "slug": "devops-incident-alerts-mid",
        "title": "Production SLO Triage & Alert Storm Deduplicator",
        "domain": "devops",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Production SLO Triage & Alert Storm Deduplicator",
            "title_zh": "生产日志 SLO 故障检测与告警风暴根因收敛",
            "domain": "devops",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Analyze HTTP access logs for SLO breaches, suppress flapping alerts during cooldown windows, and isolate root-cause services in cascading outages.",
            "summary_zh": "基于生产监控日志与微服务依赖图，实现 SLO 违约检测、抖动告警冷却抑制，以及级联故障下的根因服务收敛。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Production p99 Latency Spike Incident Triage",
                    "topic_zh": "线上接口 P99 延迟突增故障排查思路",
                    "prompt_en": "At 2 PM your checkout API's p99 latency jumps from 120ms to 3.5s while average latency barely moves and CPU stays at 25%. Walk through how you triage this incident step by step using logs, metrics, and traces.",
                    "prompt_zh": "下午 2 点结账接口的 P99 延迟从 120ms 飙升到 3.5 秒，但平均延迟变化不大且 CPU 只有 25%。请按步骤讲讲你如何结合 Metrics、Logs 和 Tracing 定位根因？",
                    "key_points": [
                        "Check recent deploys/feature flags first; inspect RED metrics (Rate/Errors/Duration)",
                        "Low CPU + high p99 points to I/O wait: DB lock contention, connection pool exhaustion, downstream timeout, GC pause",
                        "Inspect distributed traces on slow >3s spans to isolate exact downstream dependency",
                    ],
                    "follow_ups": ["Why can aggressive client retries turn a minor slowdown into a full outage (retry storm)?"],
                },
                {
                    "id": "dq_2",
                    "topic": "Kubernetes OOMKilled vs CrashLoopBackOff Debugging",
                    "topic_zh": "Kubernetes Pod OOMKilled 与 CrashLoopBackOff 排查",
                    "prompt_en": "Several pods in a Kubernetes deployment enter `CrashLoopBackOff` with exit code `137` after a traffic surge. What does exit code 137 indicate, which `kubectl` commands confirm it, and how do you fix it without blindly doubling cluster costs?",
                    "prompt_zh": "流量上涨后某 K8s Deployment 下多个 Pod 进入 `CrashLoopBackOff` 且退出码为 `137`。退出码 137 代表什么？你用哪些 `kubectl` 命令确认？在不盲目翻倍集群成本的前提下怎么根治？",
                    "key_points": [
                        "Exit code 137 = 128 + 9 (SIGKILL), typically cgroup OOMKill exceeding memory limits",
                        "`kubectl describe pod`, `kubectl logs --previous`, inspect container memory metrics/heap profile",
                        "Fix memory leak / unbounded cache / JVM/Node heap flags matching cgroup limit + HPA scaling",
                    ],
                    "follow_ups": ["What is the difference between a Liveness probe and a Readiness probe in Kubernetes?"],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Detect Error-Rate SLO Breaches",
                    "title_zh": "Part 1：检测 HTTP 5xx 错误率 SLO 违约服务",
                    "prompt_markdown_en": """### Problem Statement
Given structured HTTP access logs `logs` (`[service_name, status_code, latency_ms]`) and `max_error_rate` (float in `[0, 1]`), write `find_slo_breaches(logs, max_error_rate)` (JS/TS: `findSloBreaches(logs, maxErrorRate)`):
- A request is an **error** if `status_code >= 500`.
- A service breaches SLO if `error_count / total_count > max_error_rate` (strictly greater!).
- Return a **sorted list of breaching service names**.""",
                    "prompt_markdown_zh": """### 题目要求
给定访问日志列表 `logs`（每条为 `[service_name, status_code, latency_ms]`）和最大允许错误率 `max_error_rate`（`0~1` 浮点数），实现 `find_slo_breaches(logs, max_error_rate)`（JS/TS 为 `findSloBreaches`）：
- 当 `status_code >= 500` 时计为服务端错误（4xx 客户端错误不计入 SLO 违约）。
- 若某服务满足 `error_count / total_count > max_error_rate`（严格大于），则判定为 SLO 违约。
- 返回**按字母序排序的违约服务名列表**。""",
                    "glossary_en": {"SLO": "Service Level Objective — target reliability threshold (e.g., <1% 5xx error rate)."},
                    "glossary_zh": {"SLO（服务等级目标）": "衡量服务可靠性的量化指标阈值，如 5xx 错误率不超过 1%。"},
                    "reading_traps": ["Only 5xx (>= 500) counts as error, not 4xx", "Strictly greater than max_error_rate"],
                    "entry_function": {"python": "find_slo_breaches", "javascript": "findSloBreaches", "typescript": "findSloBreaches"},
                    "starter_code": {
                        "python": "def find_slo_breaches(logs: list[list], max_error_rate: float) -> list[str]:\n    pass\n",
                        "javascript": "function findSloBreaches(logs, maxErrorRate) {\n}\n",
                        "typescript": "function findSloBreaches(logs: [string, number, number][], maxErrorRate: number): string[] {\n  return [];\n}\n",
                    },
                    "reference_solution": {
                        "python": """def find_slo_breaches(logs: list[list], max_error_rate: float) -> list[str]:
    totals: dict[str, int] = {}
    errors: dict[str, int] = {}
    for svc, status, _ in logs:
        totals[svc] = totals.get(svc, 0) + 1
        if status >= 500:
            errors[svc] = errors.get(svc, 0) + 1
    return sorted(svc for svc, tot in totals.items() if errors.get(svc, 0) / tot > max_error_rate)
""",
                        "javascript": """function findSloBreaches(logs, maxErrorRate) {
  const totals = new Map();
  const errors = new Map();
  for (const [svc, status] of logs) {
    totals.set(svc, (totals.get(svc) || 0) + 1);
    if (status >= 500) errors.set(svc, (errors.get(svc) || 0) + 1);
  }
  return [...totals.keys()].filter((s) => (errors.get(s) || 0) / totals.get(s) > maxErrorRate).sort();
}
""",
                        "typescript": """function findSloBreaches(logs: [string, number, number][], maxErrorRate: number): string[] {
  const totals = new Map<string, number>();
  const errors = new Map<string, number>();
  for (const [svc, status] of logs) {
    totals.set(svc, (totals.get(svc) ?? 0) + 1);
    if (status >= 500) errors.set(svc, (errors.get(svc) ?? 0) + 1);
  }
  return [...totals.keys()].filter((s) => (errors.get(s) ?? 0) / totals.get(s)! > maxErrorRate).sort();
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "ignores_4xx_and_exact_threshold",
                            "args": [[["auth", 500, 20], ["auth", 200, 10], ["pay", 404, 15], ["pay", 200, 10], ["db", 503, 50], ["db", 500, 50], ["db", 200, 10]], 0.5],
                            "expected": ["db"],
                        }
                    ],
                    "hidden_tests": [
                        {"name": "empty_logs", "args": [[], 0.01], "expected": []},
                    ],
                    "expected_complexity": {"time": "O(N + S log S)", "space": "O(S)"},
                    "hint_ladder": ["Track `totals` and `errors` (`status >= 500`) per service in two hash maps."],
                    "hint_ladder_zh": ["用两个哈希表分别统计每个服务的总请求数和 5xx 错误数，再按严格大于阈值筛选排序。"],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Cooldown Alert Deduplication",
                    "title_zh": "Part 2：冷却窗口内的抖动告警去重",
                    "prompt_markdown_en": """### Problem Statement
To prevent pager fatigue, write `suppress_alerts(alerts, cooldown_sec)` (JS/TS: `suppressAlerts(alerts, cooldownSec)`):
- `alerts` is sorted chronologically: `[alert_id, service_name, timestamp_sec]`.
- Emit an alert if `service_name` has never paged before OR `timestamp_sec - last_emitted_ts >= cooldown_sec`.
- **Note**: Suppressed alerts do **NOT** reset `last_emitted_ts`!
- Return the list of emitted `alert_id`s in chronological order.""",
                    "prompt_markdown_zh": """### 题目要求
为防止值班工程师被抖动告警轰炸，实现 `suppress_alerts(alerts, cooldown_sec)`（JS/TS 为 `suppressAlerts`）：
- `alerts` 按时间升序排列，每条为 `[alert_id, service_name, timestamp_sec]`。
- 当 `service_name` 从未发送过告警，或距离**上一次实际发出告警**的时间差 `>= cooldown_sec` 时，放行该告警。
- **注意**：被抑制丢弃的告警**不能**重置冷却计时！
- 按时间顺序返回实际放行的 `alert_id` 列表。""",
                    "glossary_en": {"pager fatigue": "Alert overload caused by repetitive notifications for the same ongoing incident."},
                    "glossary_zh": {"告警疲劳": "同一故障反复触发大量重复告警导致值班人员忽略关键通知。"},
                    "reading_traps": ["Suppressed alerts must NOT update last_emitted_ts", "Boundary >= cooldown_sec IS emitted"],
                    "entry_function": {"python": "suppress_alerts", "javascript": "suppressAlerts", "typescript": "suppressAlerts"},
                    "starter_code": {
                        "python": "def suppress_alerts(alerts: list[list], cooldown_sec: int) -> list[str]:\n    pass\n",
                        "javascript": "function suppressAlerts(alerts, cooldownSec) {\n}\n",
                        "typescript": "function suppressAlerts(alerts: [string, string, number][], cooldownSec: number): string[] {\n  return [];\n}\n",
                    },
                    "reference_solution": {
                        "python": """def suppress_alerts(alerts: list[list], cooldown_sec: int) -> list[str]:
    last_sent: dict[str, int] = {}
    emitted: list[str] = []
    for aid, svc, ts in alerts:
        if svc not in last_sent or ts - last_sent[svc] >= cooldown_sec:
            last_sent[svc] = ts
            emitted.append(aid)
    return emitted
""",
                        "javascript": """function suppressAlerts(alerts, cooldownSec) {
  const lastSent = new Map();
  const emitted = [];
  for (const [aid, svc, ts] of alerts) {
    if (!lastSent.has(svc) || ts - lastSent.get(svc) >= cooldownSec) {
      lastSent.set(svc, ts);
      emitted.push(aid);
    }
  }
  return emitted;
}
""",
                        "typescript": """function suppressAlerts(alerts: [string, string, number][], cooldownSec: number): string[] {
  const lastSent = new Map<string, number>();
  const emitted: string[] = [];
  for (const [aid, svc, ts] of alerts) {
    if (!lastSent.has(svc) || ts - lastSent.get(svc)! >= cooldownSec) {
      lastSent.set(svc, ts);
      emitted.push(aid);
    }
  }
  return emitted;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "suppressed_does_not_reset_cooldown",
                            "args": [[["a1", "api", 100], ["a2", "api", 120], ["a3", "api", 160], ["a4", "db", 125]], 60],
                            "expected": ["a1", "a3", "a4"],
                        }
                    ],
                    "hidden_tests": [
                        {"name": "exact_cooldown_emits", "args": [[["a1", "s", 0], ["a2", "s", 30]], 30], "expected": ["a1", "a2"]},
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(S)"},
                    "hint_ladder": ["Store `last_sent[svc]` and update it only when an alert is actually emitted."],
                    "hint_ladder_zh": ["用哈希表记录每个服务上次真正发出告警的时间，仅在放行时更新。"],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Cascading Outage Root-Cause Isolation",
                    "title_zh": "Part 3：级联故障下的根因服务收敛",
                    "prompt_markdown_en": """### Problem Statement
When `db` goes down, `auth` and `api` (which depend on `db`) also fire alerts. Given `failing_services` and directed dependency edges `[service, dependency]` (`service` depends on `dependency`), write `identify_root_causes(failing_services, dependencies)` (JS/TS: `identifyRootCauses`):
- A failing service `S` is a **root cause** if **none of its transitive dependencies** (reachable via 1 or more dependency hops, excluding `S` itself) is also in `failing_services`.
- Return a **sorted list** of root-cause service names.""",
                    "prompt_markdown_zh": """### 题目要求
当底层 `db` 宕机时，依赖它的 `auth` 和 `api` 也会连带报警。给定当前所有告警服务集合 `failing_services` 和依赖边列表 `[service, dependency]`（表示 `service` 依赖 `dependency`），实现 `identify_root_causes(failing_services, dependencies)`（JS/TS 为 `identifyRootCauses`）：
- 如果一个告警服务 `S` 的**所有直接或间接依赖**（除自身外）中**没有任何服务在 `failing_services` 中**，则 `S` 被判定为本次级联故障的**根因服务**。
- 返回**按字母序排序的根因服务列表**。""",
                    "glossary_en": {"transitive dependency": "A dependency reachable directly or indirectly through one or more intermediate services."},
                    "glossary_zh": {"传递依赖": "通过一条或多条依赖链间接指向的下游基础服务。"},
                    "reading_traps": ["Check transitive dependencies (DFS/BFS), not just direct neighbors", "Handle cycles safely with a visited set"],
                    "entry_function": {"python": "identify_root_causes", "javascript": "identifyRootCauses", "typescript": "identifyRootCauses"},
                    "starter_code": {
                        "python": "def identify_root_causes(failing_services: list[str], dependencies: list[list[str]]) -> list[str]:\n    pass\n",
                        "javascript": "function identifyRootCauses(failingServices, dependencies) {\n}\n",
                        "typescript": "function identifyRootCauses(failingServices: string[], dependencies: [string, string][]): string[] {\n  return [];\n}\n",
                    },
                    "reference_solution": {
                        "python": """def identify_root_causes(failing_services: list[str], dependencies: list[list[str]]) -> list[str]:
    failing = set(failing_services)
    adj: dict[str, list[str]] = {}
    for svc, dep in dependencies:
        adj.setdefault(svc, []).append(dep)

    def has_failing_dep(start: str) -> bool:
        visited = {start}
        stack = list(adj.get(start, []))
        while stack:
            cur = stack.pop()
            if cur in visited:
                continue
            visited.add(cur)
            if cur in failing:
                return True
            stack.extend(adj.get(cur, []))
        return False

    return sorted(s for s in failing if not has_failing_dep(s))
""",
                        "javascript": """function identifyRootCauses(failingServices, dependencies) {
  const failing = new Set(failingServices);
  const adj = new Map();
  for (const [svc, dep] of dependencies) {
    if (!adj.has(svc)) adj.set(svc, []);
    adj.get(svc).push(dep);
  }
  const hasFailingDep = (start) => {
    const visited = new Set([start]);
    const stack = [...(adj.get(start) || [])];
    while (stack.length) {
      const cur = stack.pop();
      if (visited.has(cur)) continue;
      visited.add(cur);
      if (failing.has(cur)) return true;
      for (const nxt of adj.get(cur) || []) stack.push(nxt);
    }
    return false;
  };
  return [...failing].filter((s) => !hasFailingDep(s)).sort();
}
""",
                        "typescript": """function identifyRootCauses(failingServices: string[], dependencies: [string, string][]): string[] {
  const failing = new Set<string>(failingServices);
  const adj = new Map<string, string[]>();
  for (const [svc, dep] of dependencies) {
    if (!adj.has(svc)) adj.set(svc, []);
    adj.get(svc)!.push(dep);
  }
  const hasFailingDep = (start: string): boolean => {
    const visited = new Set<string>([start]);
    const stack = [...(adj.get(start) || [])];
    while (stack.length) {
      const cur = stack.pop()!;
      if (visited.has(cur)) continue;
      visited.add(cur);
      if (failing.has(cur)) return true;
      for (const nxt of adj.get(cur) || []) stack.push(nxt);
    }
    return false;
  };
  return [...failing].filter((s) => !hasFailingDep(s)).sort();
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "transitive_dependency_through_healthy_proxy",
                            "args": [["web", "db", "cache"], [["web", "api"], ["api", "db"]]],
                            "expected": ["cache", "db"],
                        }
                    ],
                    "hidden_tests": [
                        {"name": "no_dependencies", "args": [["b", "a"], []], "expected": ["a", "b"]},
                    ],
                    "expected_complexity": {"time": "O(F * (V + E))", "space": "O(V + E)"},
                    "hint_ladder": ["For each failing service, run DFS/BFS along `svc -> dep` to see if any downstream node is also failing."],
                    "hint_ladder_zh": ["对每个告警服务沿 `svc -> dep` 方向做一次 DFS/BFS，若下游完全没有其他告警服务即为根因。"],
                },
            ],
        },
    },

    # =========================================================================
    # DEVOPS 2 (Senior): Kubernetes Rolling Deployment & AZ Capacity Planner
    # =========================================================================
    {
        "slug": "devops-rolling-deploy-senior",
        "title": "Kubernetes Rolling Deployment & AZ Capacity Planner",
        "domain": "devops",
        "level": "senior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Kubernetes Rolling Deployment & AZ Capacity Planner",
            "title_zh": "K8s 发布配置校验、滚动发布波次与跨可用区调度",
            "domain": "devops",
            "level": "senior",
            "template_type": "standard_60",
            "summary_en": "Validate Kubernetes deployment specs, plan zero-downtime rolling waves, and spread replicas across availability zones.",
            "summary_zh": "实现容器部署清单合规校验、满足最小可用副本数的安全滚动发布波次规划，以及跨可用区高可用均衡调度。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Zero-Downtime Rollouts: Canary vs Blue/Green",
                    "topic_zh": "零停机发布策略：金丝雀与蓝绿发布权衡",
                    "prompt_en": "Compare Blue/Green deployment vs Canary rollout for a stateful-adjacent payment API with a database schema migration. How do you guarantee backward compatibility during the overlap window when v1 and v2 pods run simultaneously?",
                    "prompt_zh": "对于伴随数据库表结构变更的支付 API，对比蓝绿发布与金丝雀发布的优劣。在 v1 与 v2 实例同时在线的过渡窗口，如何用 Expand-Contract 模式保证向后兼容？",
                    "key_points": [
                        "Expand-Contract (dual-write / additive columns first, drop old column in later release)",
                        "Blue/Green requires 2x capacity but instant rollback; Canary limits blast radius incrementally",
                        "Graceful shutdown (SIGTERM + preStop hook + readiness drain)",
                    ],
                    "follow_ups": ["Why does a pod sometimes still receive HTTP requests for 1-2 seconds after receiving SIGTERM?"],
                },
                {
                    "id": "dq_2",
                    "topic": "Terraform State Drift & CI/CD Secret Hygiene",
                    "topic_zh": "Terraform 状态漂移治理与 CI/CD 密钥安全",
                    "prompt_en": "An engineer manually hot-fixed a production AWS security group in the console, causing Terraform drift. How do you detect and reconcile drift safely, and how do you avoid storing long-lived cloud access keys in GitHub Actions?",
                    "prompt_zh": "同事在云控制台手动改了生产安全组导致 Terraform State 漂移，你如何安全发现并收敛漂移？又该如何避免在 CI/CD 里配置长期静态云密钥？",
                    "key_points": [
                        "Scheduled `terraform plan` drift alerts + import/code reconciliation + least-privilege read-only console policy",
                        "OIDC federated short-lived credentials instead of static AWS_ACCESS_KEY_ID",
                        "Remote state locking (S3 + DynamoDB / Terraform Cloud)",
                    ],
                    "follow_ups": ["What goes wrong if two CI pipelines run `terraform apply` concurrently without state locking?"],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Validate Deployment Manifests",
                    "title_zh": "Part 1：校验容器部署清单合规性",
                    "prompt_markdown_en": """### Problem Statement
Given deployment dicts `manifests` with keys `name`, `replicas`, `cpu_request`, `cpu_limit`, `readiness_probe` (bool), write `validate_manifests(manifests)` (JS/TS: `validateManifests`) returning a dict `{name: sorted_list_of_error_codes}` for manifests with **at least 1 violation**:
- `"LOW_REPLICAS"` if `replicas < 2`
- `"INVALID_CPU"` if `cpu_request <= 0` or `cpu_limit < cpu_request`
- `"NO_READINESS_PROBE"` if not `readiness_probe`""",
                    "prompt_markdown_zh": """### 题目要求
给定容器部署配置列表 `manifests`（键包含 `name`、`replicas`、`cpu_request`、`cpu_limit`、`readiness_probe`），实现 `validate_manifests(manifests)`（JS/TS 为 `validateManifests`），对**存在至少 1 项违规**的服务返回 `{name: 排序后的错误码列表}`：
- `replicas < 2` → `"LOW_REPLICAS"`
- `cpu_request <= 0` 或 `cpu_limit < cpu_request` → `"INVALID_CPU"`
- `readiness_probe` 为假 → `"NO_READINESS_PROBE"`""",
                    "glossary_en": {"readiness probe": "Health check telling Kubernetes when a pod is ready to receive live traffic."},
                    "glossary_zh": {"就绪探针 (Readiness Probe)": "告知 K8s 容器是否已就绪可以接入线上流量的健康检查。"},
                    "reading_traps": ["Omit fully valid services from the output dict", "Sort each service's error codes alphabetically"],
                    "entry_function": {"python": "validate_manifests", "javascript": "validateManifests", "typescript": "validateManifests"},
                    "starter_code": {
                        "python": "def validate_manifests(manifests: list[dict]) -> dict[str, list[str]]:\n    pass\n",
                        "javascript": "function validateManifests(manifests) {\n}\n",
                        "typescript": "function validateManifests(manifests: any[]): Record<string, string[]> {\n  return {};\n}\n",
                    },
                    "reference_solution": {
                        "python": """def validate_manifests(manifests: list[dict]) -> dict[str, list[str]]:
    res: dict[str, list[str]] = {}
    for m in manifests:
        errs = []
        if m.get("replicas", 0) < 2:
            errs.append("LOW_REPLICAS")
        req, lim = m.get("cpu_request", 0), m.get("cpu_limit", 0)
        if req <= 0 or lim < req:
            errs.append("INVALID_CPU")
        if not m.get("readiness_probe"):
            errs.append("NO_READINESS_PROBE")
        if errs:
            res[m["name"]] = sorted(errs)
    return res
""",
                        "javascript": """function validateManifests(manifests) {
  const res = {};
  for (const m of manifests) {
    const errs = [];
    if ((m.replicas || 0) < 2) errs.push("LOW_REPLICAS");
    if ((m.cpu_request || 0) <= 0 || (m.cpu_limit || 0) < (m.cpu_request || 0)) errs.push("INVALID_CPU");
    if (!m.readiness_probe) errs.push("NO_READINESS_PROBE");
    if (errs.length) res[m.name] = errs.sort();
  }
  return res;
}
""",
                        "typescript": """function validateManifests(manifests: any[]): Record<string, string[]> {
  const res: Record<string, string[]> = {};
  for (const m of manifests) {
    const errs: string[] = [];
    if ((m.replicas || 0) < 2) errs.push("LOW_REPLICAS");
    if ((m.cpu_request || 0) <= 0 || (m.cpu_limit || 0) < (m.cpu_request || 0)) errs.push("INVALID_CPU");
    if (!m.readiness_probe) errs.push("NO_READINESS_PROBE");
    if (errs.length) res[m.name] = errs.sort();
  }
  return res;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "mixed_valid_and_invalid_manifests",
                            "args": [[
                                {"name": "api", "replicas": 3, "cpu_request": 200, "cpu_limit": 500, "readiness_probe": True},
                                {"name": "worker", "replicas": 1, "cpu_request": 500, "cpu_limit": 200, "readiness_probe": False},
                            ]],
                            "expected": {"worker": ["INVALID_CPU", "LOW_REPLICAS", "NO_READINESS_PROBE"]},
                        }
                    ],
                    "hidden_tests": [
                        {"name": "equal_request_and_limit_is_valid", "args": [[{"name": "ok", "replicas": 2, "cpu_request": 100, "cpu_limit": 100, "readiness_probe": True}]], "expected": {}},
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(N)"},
                    "hint_ladder": ["Check all three rules per manifest, sort `errs`, and only include keys with non-empty errors."],
                    "hint_ladder_zh": ["逐条校验三项规则并排序错误码，完全合规的服务不要写入返回字典。"],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Safe Rolling Wave Planner",
                    "title_zh": "Part 2：最小可用约束下的滚动发布波次规划",
                    "prompt_markdown_en": """### Problem Statement
You are upgrading `total_replicas` pods from v1 to v2 in sequential waves. In each wave, at most `max_batch` pods can be replaced, AND at least `min_available` pods must stay healthy (unchanged/already upgraded) during the wave—meaning wave size cannot exceed `min(max_batch, total_replicas - min_available)`.

Write `plan_rollout_waves(total_replicas, min_available, max_batch)` (JS/TS: `planRolloutWaves`) returning the list of wave sizes (using maximum safe batch size per wave). If no safe progress is possible (`max_batch <= 0` or `total_replicas - min_available <= 0`), return `[]`.""",
                    "prompt_markdown_zh": """### 题目要求
需要将 `total_replicas` 个实例按波次从 v1 滚动升级到 v2：每波最多替换 `max_batch` 个，同时必须保证升级期间至少有 `min_available` 个实例持续在线（因此单波上限为 `min(max_batch, total_replicas - min_available)`）。

实现 `plan_rollout_waves(total_replicas, min_available, max_batch)`（JS/TS 为 `planRolloutWaves`），返回每波替换的实例数列表（每波尽量取最大安全步长）。若无法安全推进（步长 `<= 0`），返回 `[]`。""",
                    "glossary_en": {"PodDisruptionBudget (PDB)": "Policy ensuring a minimum number of replicas stay available during voluntary disruptions."},
                    "glossary_zh": {"PDB（中断预算）": "保证滚动升级或节点维护期间至少保留多少健康副本在线的策略。"},
                    "reading_traps": ["Return [] when total_replicas <= min_available (step <= 0)", "Final wave takes min(step, remaining)"],
                    "entry_function": {"python": "plan_rollout_waves", "javascript": "planRolloutWaves", "typescript": "planRolloutWaves"},
                    "starter_code": {
                        "python": "def plan_rollout_waves(total_replicas: int, min_available: int, max_batch: int) -> list[int]:\n    pass\n",
                        "javascript": "function planRolloutWaves(totalReplicas, minAvailable, maxBatch) {\n}\n",
                        "typescript": "function planRolloutWaves(totalReplicas: number, minAvailable: number, maxBatch: number): number[] {\n  return [];\n}\n",
                    },
                    "reference_solution": {
                        "python": """def plan_rollout_waves(total_replicas: int, min_available: int, max_batch: int) -> list[int]:
    if total_replicas <= 0:
        return []
    step = min(max_batch, total_replicas - min_available)
    if step <= 0:
        return []
    waves = []
    rem = total_replicas
    while rem > 0:
        batch = min(step, rem)
        waves.append(batch)
        rem -= batch
    return waves
""",
                        "javascript": """function planRolloutWaves(totalReplicas, minAvailable, maxBatch) {
  if (totalReplicas <= 0) return [];
  const step = Math.min(maxBatch, totalReplicas - minAvailable);
  if (step <= 0) return [];
  const waves = [];
  let rem = totalReplicas;
  while (rem > 0) {
    const batch = Math.min(step, rem);
    waves.push(batch);
    rem -= batch;
  }
  return waves;
}
""",
                        "typescript": """function planRolloutWaves(totalReplicas: number, minAvailable: number, maxBatch: number): number[] {
  if (totalReplicas <= 0) return [];
  const step = Math.min(maxBatch, totalReplicas - minAvailable);
  if (step <= 0) return [];
  const waves: number[] = [];
  let rem = totalReplicas;
  while (rem > 0) {
    const batch = Math.min(step, rem);
    waves.push(batch);
    rem -= batch;
  }
  return waves;
}
""",
                    },
                    "visible_tests": [
                        {"name": "constrained_by_min_available", "args": [7, 5, 4], "expected": [2, 2, 2, 1]},
                    ],
                    "hidden_tests": [
                        {"name": "impossible_pdb_returns_empty", "args": [3, 3, 1], "expected": []},
                    ],
                    "expected_complexity": {"time": "O(W)", "space": "O(W)"},
                    "hint_ladder": ["Compute `step = min(max_batch, total_replicas - min_available)` first."],
                    "hint_ladder_zh": ["先算出单波最大安全步长 `step = min(max_batch, total_replicas - min_available)`，若 `<= 0` 直接返回空列表。"],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Balanced Multi-AZ Pod Placement",
                    "title_zh": "Part 3：跨可用区（Multi-AZ）高可用副本调度",
                    "prompt_markdown_en": """### Problem Statement
Given a dict `az_capacity` (`{az_name: free_slots}`) and `replicas` pods to place, write `schedule_pods(az_capacity, replicas)` (JS/TS: `schedulePods`) returning `{az_name: placed_count}`:
- Place pods one by one, always choosing the eligible AZ (`free_slots > placed`) with the **fewest currently placed pods**; tie-break by **largest remaining free capacity**, then **alphabetically smallest `az_name`**.
- If total capacity across all AZs `< replicas`, return `{}`.""",
                    "prompt_markdown_zh": """### 题目要求
给定各可用区剩余槽位 `az_capacity`（`{az_name: free_slots}`）与待调度副本数 `replicas`，实现 `schedule_pods(az_capacity, replicas)`（JS/TS 为 `schedulePods`），返回 `{az_name: 分配数量}`：
- 逐个放置 Pod，每次从尚有空位的可用区中优先选择**当前已放置数最少**的区；并列时优先选**剩余容量最大**的区；再并列按 `az_name` 字母序最小。
- 若全部可用区总容量 `< replicas`，无法满足需求，返回 `{}`。""",
                    "glossary_en": {"topology spread": "Distributing replicas evenly across failure domains (AZs) for high availability."},
                    "glossary_zh": {"拓扑均衡分布": "将副本尽量平均分散到多个可用区以抵御单区故障。"},
                    "reading_traps": ["Check sum(az_capacity.values()) < replicas up front", "Include all AZ keys (even with 0 placed) or only non-empty? Include all input AZ keys with their final placed integer count!"],
                    "entry_function": {"python": "schedule_pods", "javascript": "schedulePods", "typescript": "schedulePods"},
                    "starter_code": {
                        "python": "def schedule_pods(az_capacity: dict[str, int], replicas: int) -> dict[str, int]:\n    pass\n",
                        "javascript": "function schedulePods(azCapacity, replicas) {\n}\n",
                        "typescript": "function schedulePods(azCapacity: Record<string, number>, replicas: number): Record<string, number> {\n  return {};\n}\n",
                    },
                    "reference_solution": {
                        "python": """def schedule_pods(az_capacity: dict[str, int], replicas: int) -> dict[str, int]:
    if sum(max(0, v) for v in az_capacity.values()) < replicas:
        return {}
    placed = {az: 0 for az in az_capacity}
    rem = {az: max(0, v) for az, v in az_capacity.items()}
    for _ in range(replicas):
        best = min(
            (az for az in az_capacity if rem[az] > 0),
            key=lambda az: (placed[az], -rem[az], az),
        )
        placed[best] += 1
        rem[best] -= 1
    return placed
""",
                        "javascript": """function schedulePods(azCapacity, replicas) {
  const keys = Object.keys(azCapacity);
  const total = keys.reduce((acc, k) => acc + Math.max(0, azCapacity[k]), 0);
  if (total < replicas) return {};
  const placed = {};
  const rem = {};
  for (const k of keys) {
    placed[k] = 0;
    rem[k] = Math.max(0, azCapacity[k]);
  }
  for (let i = 0; i < replicas; i++) {
    const eligible = keys.filter((k) => rem[k] > 0);
    eligible.sort((a, b) => placed[a] - placed[b] || rem[b] - rem[a] || a.localeCompare(b));
    const best = eligible[0];
    placed[best]++;
    rem[best]--;
  }
  return placed;
}
""",
                        "typescript": """function schedulePods(azCapacity: Record<string, number>, replicas: number): Record<string, number> {
  const keys = Object.keys(azCapacity);
  const total = keys.reduce((acc, k) => acc + Math.max(0, azCapacity[k]), 0);
  if (total < replicas) return {};
  const placed: Record<string, number> = {};
  const rem: Record<string, number> = {};
  for (const k of keys) {
    placed[k] = 0;
    rem[k] = Math.max(0, azCapacity[k]);
  }
  for (let i = 0; i < replicas; i++) {
    const eligible = keys.filter((k) => rem[k] > 0);
    eligible.sort((a, b) => placed[a] - placed[b] || rem[b] - rem[a] || a.localeCompare(b));
    const best = eligible[0];
    placed[best]++;
    rem[best]--;
  }
  return placed;
}
""",
                    },
                    "visible_tests": [
                        {"name": "even_spread_with_capacity_tiebreak", "args": [{"az-a": 1, "az-b": 4, "az-c": 3}, 5], "expected": {"az-a": 1, "az-b": 2, "az-c": 2}},
                    ],
                    "hidden_tests": [
                        {"name": "insufficient_capacity", "args": [{"az-a": 1, "az-b": 1}, 3], "expected": {}},
                    ],
                    "expected_complexity": {"time": "O(R * Z)", "space": "O(Z)"},
                    "hint_ladder": ["Pick the AZ minimizing `(placed[az], -rem[az], az)` on each placement step."],
                    "hint_ladder_zh": ["每放一个副本，按 `(已放数量升序, 剩余容量降序, az名升序)` 选最优可用区即可。"],
                },
            ],
        },
    },

    # =========================================================================
    # QA 1 (Mid): API Schema Contract Validator & Flaky Test Analyzer
    # =========================================================================
    {
        "slug": "qa-api-contract-mid",
        "title": "API Schema Contract Validator & Flaky Test Analyzer",
        "domain": "qa",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "API Schema Contract Validator & Flaky Test Analyzer",
            "title_zh": "API 契约断言引擎、Flaky 用例检测与受影响回归筛选",
            "domain": "qa",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Build a JSON API contract validator, detect flaky CI tests from run history, and select impacted regression tests for changed modules.",
            "summary_zh": "面向测试开发（SDET）岗位：实现 API 契约校验器、CI 不稳定（Flaky）测试归因识别，以及代码变更受影响用例精准筛选。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Diagnosing & Eliminating Flaky E2E Tests in CI",
                    "topic_zh": "CI 中 Flaky（偶发失败）端到端测试的治理策略",
                    "prompt_en": "Your CI pipeline runs 300 Playwright E2E tests and 15% of PR builds fail intermittently due to flaky tests, destroying developer trust. What are the top root causes of flakiness, and how would you systematically quarantine and fix them?",
                    "prompt_zh": "CI 里有 300 条 Playwright E2E 测试，现在 15% 的 PR 会因为偶发失败（Flaky）红灯，团队对自动化测试失去信任。Flaky 最常见的根因有哪些？你会如何建立隔离和根治机制？",
                    "key_points": [
                        "Root causes: hardcoded sleeps instead of condition waits, shared mutable test data, time/timezone sensitivity, unstable external mocks",
                        "Auto-quarantine flaky specs with tracking metrics & SLA instead of silent infinite retries",
                        "Push coverage down the test pyramid (unit + API contract tests) and isolate per-test fixtures",
                    ],
                    "follow_ups": ["Why is blindly setting `retries: 5` on all E2E tests dangerous?"],
                },
                {
                    "id": "dq_2",
                    "topic": "Consumer-Driven Contract Testing in Microservices",
                    "topic_zh": "微服务架构下的契约测试（Contract Testing）",
                    "prompt_en": "Why do full multi-service staging environments become a bottleneck for release velocity, and how does consumer-driven contract testing (e.g., Pact or OpenAPI schema validation) catch breaking API changes earlier?",
                    "prompt_zh": "为什么微服务数量多了之后全链路联调测试环境会成为发布瓶颈？消费者驱动的契约测试（如 Pact / OpenAPI 契约校验）是如何提前拦住破坏性接口变更的？",
                    "key_points": [
                        "Shared staging suffers version drift, environment flakiness, and deployment queuing",
                        "Consumers publish expected request/response contracts; providers verify them independently in CI",
                        "Catches missing fields, type changes, and enum breakages before merge",
                    ],
                    "follow_ups": ["What kinds of bugs can contract tests NOT catch on their own?"],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: JSON API Contract Validator",
                    "title_zh": "Part 1：JSON 响应契约校验引擎",
                    "prompt_markdown_en": """### Problem Statement
Write `validate_contract(payload, schema)` (JS/TS: `validateContract(payload, schema)`) where `schema` maps each expected field name to a rule dict:
`{"type": "str"|"int"|"bool"|"list", "required": bool, "min": optional_int, "max": optional_int}`.
- Check every field in `schema` in **alphabetical key order**:
  - If missing (or `None`) and `required` is True → append `"<field>:missing"`.
  - If present (and not `None`): verify type (`"int"` rejects `bool` in Python!). If wrong type → append `"<field>:type"`.
  - If `"int"` and valid type, check `min` / `max` bounds (inclusive); if violated → append `"<field>:range"`.
- Return the list of violation strings (empty list `[]` if valid).""",
                    "prompt_markdown_zh": """### 题目要求
实现 `validate_contract(payload, schema)`（JS/TS 为 `validateContract`），其中 `schema` 定义每个字段的校验规则：`{"type": "str"|"int"|"bool"|"list", "required": bool, "min": 可选下界, "max": 可选上界}`：
- 按字段名字母升序检查：
  - 若字段缺失或为 `None` 且 `required` 为 True → 记录 `"<field>:missing"`；
  - 若存在且非空，校验类型（注意 Python 中 `int` 必须排除 `bool`），不符 → 记录 `"<field>:type"`；
  - 若类型为 `"int"` 且设置了 `min`/`max`（闭区间），越界 → 记录 `"<field>:range"`。
- 返回所有违规项列表（全部合规则返回 `[]`）。""",
                    "glossary_en": {"schema contract": "Formal specification of expected field names, data types, and value bounds in an API payload."},
                    "glossary_zh": {"接口契约": "对 API 返回字段名、数据类型及取值范围的自动化断言规范。"},
                    "reading_traps": ["In Python bool is a subclass of int; reject bool for type=='int'", "Sort schema keys alphabetically"],
                    "entry_function": {"python": "validate_contract", "javascript": "validateContract", "typescript": "validateContract"},
                    "starter_code": {
                        "python": "def validate_contract(payload: dict, schema: dict) -> list[str]:\n    pass\n",
                        "javascript": "function validateContract(payload, schema) {\n}\n",
                        "typescript": "function validateContract(payload: Record<string, any>, schema: Record<string, any>): string[] {\n  return [];\n}\n",
                    },
                    "reference_solution": {
                        "python": """def validate_contract(payload: dict, schema: dict) -> list[str]:
    errors = []
    for field in sorted(schema.keys()):
        rule = schema[field]
        val = payload.get(field)
        if val is None:
            if rule.get("required"):
                errors.append(f"{field}:missing")
            continue
        t = rule.get("type")
        ok = (
            (t == "str" and isinstance(val, str))
            or (t == "bool" and isinstance(val, bool))
            or (t == "int" and isinstance(val, int) and not isinstance(val, bool))
            or (t == "list" and isinstance(val, list))
        )
        if not ok:
            errors.append(f"{field}:type")
            continue
        if t == "int":
            if ("min" in rule and val < rule["min"]) or ("max" in rule and val > rule["max"]):
                errors.append(f"{field}:range")
    return errors
""",
                        "javascript": """function validateContract(payload, schema) {
  const errors = [];
  for (const field of Object.keys(schema).sort()) {
    const rule = schema[field];
    const val = payload[field];
    if (val === undefined || val === null) {
      if (rule.required) errors.push(`${field}:missing`);
      continue;
    }
    const t = rule.type;
    const ok =
      (t === "str" && typeof val === "string") ||
      (t === "bool" && typeof val === "boolean") ||
      (t === "int" && Number.isInteger(val)) ||
      (t === "list" && Array.isArray(val));
    if (!ok) {
      errors.push(`${field}:type`);
      continue;
    }
    if (t === "int") {
      if ((rule.min !== undefined && val < rule.min) || (rule.max !== undefined && val > rule.max)) {
        errors.push(`${field}:range`);
      }
    }
  }
  return errors;
}
""",
                        "typescript": """function validateContract(payload: Record<string, any>, schema: Record<string, any>): string[] {
  const errors: string[] = [];
  for (const field of Object.keys(schema).sort()) {
    const rule = schema[field];
    const val = payload[field];
    if (val === undefined || val === null) {
      if (rule.required) errors.push(`${field}:missing`);
      continue;
    }
    const t = rule.type;
    const ok =
      (t === "str" && typeof val === "string") ||
      (t === "bool" && typeof val === "boolean") ||
      (t === "int" && Number.isInteger(val)) ||
      (t === "list" && Array.isArray(val));
    if (!ok) {
      errors.push(`${field}:type`);
      continue;
    }
    if (t === "int") {
      if ((rule.min !== undefined && val < rule.min) || (rule.max !== undefined && val > rule.max)) {
        errors.push(`${field}:range`);
      }
    }
  }
  return errors;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "missing_type_and_range_errors",
                            "args": [
                                {"age": 150, "active": "yes"},
                                {"id": {"type": "str", "required": True}, "age": {"type": "int", "required": True, "min": 0, "max": 120}, "active": {"type": "bool", "required": False}},
                            ],
                            "expected": ["active:type", "age:range", "id:missing"],
                        }
                    ],
                    "hidden_tests": [
                        {"name": "bool_rejected_for_int", "args": [{"count": True}, {"count": {"type": "int", "required": True}}], "expected": ["count:type"]},
                    ],
                    "expected_complexity": {"time": "O(K log K)", "space": "O(K)"},
                    "hint_ladder": ["Sort schema keys first and guard `not isinstance(val, bool)` when checking `int`."],
                    "hint_ladder_zh": ["先对 schema 字段名排序，校验 int 时记得排除 bool，并在类型正确后再判断 min/max。"],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Detect Flaky Tests from CI History",
                    "title_zh": "Part 2：从 CI 执行历史中识别 Flaky 测试用例",
                    "prompt_markdown_en": """### Problem Statement
Given chronological CI execution records `runs` (`[test_id, commit_sha, passed_bool]`), a test is classified as **flaky** if on the **exact same `commit_sha`** it recorded **both a pass (`True`) and a fail (`False`)** (proving non-determinism without any code change!).

Write `detect_flaky_tests(runs)` (JS/TS: `detectFlakyTests`) returning a **sorted list of unique flaky `test_id`s**.""",
                    "prompt_markdown_zh": """### 题目要求
给定 CI 测试执行记录 `runs`（每条为 `[test_id, commit_sha, passed_bool]`）。如果某条用例在**同一个 `commit_sha`** 上既出现过通过（`True`）又出现过失败（`False`），说明代码没变但结果不稳定，即判定为 **Flaky 用例**。

实现 `detect_flaky_tests(runs)`（JS/TS 为 `detectFlakyTests`），返回**去重且按字母排序的 Flaky `test_id` 列表**。""",
                    "glossary_en": {"non-determinism": "Producing different test outcomes on identical source code and inputs."},
                    "glossary_zh": {"非确定性 (Flaky)": "相同代码版本下多次运行出现时过时挂的随机结果。"},
                    "reading_traps": ["A test that fails on commit A and passes after a fix on commit B is NOT flaky—only mixed outcomes on the SAME commit_sha count!"],
                    "entry_function": {"python": "detect_flaky_tests", "javascript": "detectFlakyTests", "typescript": "detectFlakyTests"},
                    "starter_code": {
                        "python": "def detect_flaky_tests(runs: list[list]) -> list[str]:\n    pass\n",
                        "javascript": "function detectFlakyTests(runs) {\n}\n",
                        "typescript": "function detectFlakyTests(runs: [string, string, boolean][]): string[] {\n  return [];\n}\n",
                    },
                    "reference_solution": {
                        "python": """def detect_flaky_tests(runs: list[list]) -> list[str]:
    outcomes: dict[tuple[str, str], set[bool]] = {}
    flaky = set()
    for tid, sha, passed in runs:
        s = outcomes.setdefault((tid, sha), set())
        s.add(bool(passed))
        if len(s) == 2:
            flaky.add(tid)
    return sorted(flaky)
""",
                        "javascript": """function detectFlakyTests(runs) {
  const outcomes = new Map();
  const flaky = new Set();
  for (const [tid, sha, passed] of runs) {
    const key = `${tid}::${sha}`;
    if (!outcomes.has(key)) outcomes.set(key, new Set());
    outcomes.get(key).add(Boolean(passed));
    if (outcomes.get(key).size === 2) flaky.add(tid);
  }
  return [...flaky].sort();
}
""",
                        "typescript": """function detectFlakyTests(runs: [string, string, boolean][]): string[] {
  const outcomes = new Map<string, Set<boolean>>();
  const flaky = new Set<string>();
  for (const [tid, sha, passed] of runs) {
    const key = `${tid}::${sha}`;
    if (!outcomes.has(key)) outcomes.set(key, new Set());
    outcomes.get(key)!.add(Boolean(passed));
    if (outcomes.get(key)!.size === 2) flaky.add(tid);
  }
  return [...flaky].sort();
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "same_commit_flip_vs_real_bugfix",
                            "args": [[["t1", "c1", False], ["t1", "c1", True], ["t2", "c1", False], ["t2", "c2", True], ["t3", "c1", False], ["t3", "c1", False]]],
                            "expected": ["t1"],
                        }
                    ],
                    "hidden_tests": [
                        {"name": "empty_runs", "args": [[]], "expected": []},
                    ],
                    "expected_complexity": {"time": "O(N + T log T)", "space": "O(N)"},
                    "hint_ladder": ["Group boolean outcomes in a set keyed by `(test_id, commit_sha)`; size 2 means flaky."],
                    "hint_ladder_zh": ["用 `(test_id, commit_sha)` 做键记录结果集合，集合大小为 2 即同时存在过和挂。"],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Impacted Regression Suite Selector",
                    "title_zh": "Part 3：基于代码依赖图的受影响回归用例精准筛选",
                    "prompt_markdown_en": """### Problem Statement
To speed up PR checks, only run tests affected by changed modules. You are given:
- `changed_modules`: list of modified module names
- `module_deps`: list of `[module, dependency]` (`module` imports/depends on `dependency`, so changing `dependency` impacts `module`!)
- `test_targets`: dict mapping `test_id` → list of modules directly exercised by that test

Write `select_impacted_tests(changed_modules, module_deps, test_targets)` (JS/TS: `selectImpactedTests`) returning a **sorted list of all `test_id`s** that exercise any changed module **or any transitively impacted downstream module**.""",
                    "prompt_markdown_zh": """### 题目要求
为了加速 PR 回归，只跑受本次改动影响的测试用例。给定：
- `changed_modules`：本次修改的模块列表
- `module_deps`：`[module, dependency]` 边列表（`module` 依赖 `dependency`，因此改动 `dependency` 会向上游波及 `module`！）
- `test_targets`：字典 `{test_id: 该用例直接测试的模块列表}`

实现 `select_impacted_tests(changed_modules, module_deps, test_targets)`（JS/TS 为 `selectImpactedTests`），返回所有直接或间接覆盖到受影响模块的**排序 `test_id` 列表**。""",
                    "glossary_en": {"reverse dependency traversal": "Walking from changed libraries upward to every consumer module that depends on them."},
                    "glossary_zh": {"反向依赖传播": "从改动的基础模块出发，沿反向边找出所有直接或间接引用它的上层模块。"},
                    "reading_traps": ["Build reverse graph `dep -> [dependent_modules]` to propagate impact from changed modules upward"],
                    "entry_function": {"python": "select_impacted_tests", "javascript": "selectImpactedTests", "typescript": "selectImpactedTests"},
                    "starter_code": {
                        "python": "def select_impacted_tests(changed_modules: list[str], module_deps: list[list[str]], test_targets: dict[str, list[str]]) -> list[str]:\n    pass\n",
                        "javascript": "function selectImpactedTests(changedModules, moduleDeps, testTargets) {\n}\n",
                        "typescript": "function selectImpactedTests(changedModules: string[], moduleDeps: [string, string][], testTargets: Record<string, string[]>): string[] {\n  return [];\n}\n",
                    },
                    "reference_solution": {
                        "python": """def select_impacted_tests(changed_modules: list[str], module_deps: list[list[str]], test_targets: dict[str, list[str]]) -> list[str]:
    rev: dict[str, list[str]] = {}
    for mod, dep in module_deps:
        rev.setdefault(dep, []).append(mod)
    impacted = set(changed_modules)
    stack = list(impacted)
    while stack:
        cur = stack.pop()
        for parent in rev.get(cur, []):
            if parent not in impacted:
                impacted.add(parent)
                stack.append(parent)
    return sorted(tid for tid, mods in test_targets.items() if any(m in impacted for m in mods))
""",
                        "javascript": """function selectImpactedTests(changedModules, moduleDeps, testTargets) {
  const rev = new Map();
  for (const [mod, dep] of moduleDeps) {
    if (!rev.has(dep)) rev.set(dep, []);
    rev.get(dep).push(mod);
  }
  const impacted = new Set(changedModules);
  const stack = [...impacted];
  while (stack.length) {
    const cur = stack.pop();
    for (const parent of rev.get(cur) || []) {
      if (!impacted.has(parent)) {
        impacted.add(parent);
        stack.push(parent);
      }
    }
  }
  return Object.keys(testTargets).filter((tid) => testTargets[tid].some((m) => impacted.has(m))).sort();
}
""",
                        "typescript": """function selectImpactedTests(changedModules: string[], moduleDeps: [string, string][], testTargets: Record<string, string[]>): string[] {
  const rev = new Map<string, string[]>();
  for (const [mod, dep] of moduleDeps) {
    if (!rev.has(dep)) rev.set(dep, []);
    rev.get(dep)!.push(mod);
  }
  const impacted = new Set<string>(changedModules);
  const stack = [...impacted];
  while (stack.length) {
    const cur = stack.pop()!;
    for (const parent of rev.get(cur) || []) {
      if (!impacted.has(parent)) {
        impacted.add(parent);
        stack.push(parent);
      }
    }
  }
  return Object.keys(testTargets).filter((tid) => testTargets[tid].some((m) => impacted.has(m))).sort();
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "propagates_upward_to_tests",
                            "args": [["utils"], [["auth", "utils"], ["checkout", "auth"]], {"t_checkout": ["checkout"], "t_search": ["search"], "t_utils": ["utils"]}],
                            "expected": ["t_checkout", "t_utils"],
                        }
                    ],
                    "hidden_tests": [
                        {"name": "no_changes", "args": [[], [["a", "b"]], {"t1": ["a"]}], "expected": []},
                    ],
                    "expected_complexity": {"time": "O(V + E + T * M)", "space": "O(V + E)"},
                    "hint_ladder": ["Invert edges `dep -> mod`, BFS from `changed_modules` to find all impacted modules, then filter `test_targets`."],
                    "hint_ladder_zh": ["先建反向依赖表 `dep -> mod`，从 `changed_modules` 做 BFS 找出所有受波及模块，再筛选命中的测试。"],
                },
            ],
        },
    },

    # =========================================================================
    # QA 2 (Junior): Business Boundary Rules & Release Gate Evaluator
    # =========================================================================
    {
        "slug": "qa-release-gate-junior",
        "title": "Checkout Rules Verification & Release Quality Gate",
        "domain": "qa",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Checkout Rules Verification & Release Quality Gate",
            "title_zh": "业务边界规则校验、崩溃堆栈聚类与发布质量门禁",
            "domain": "qa",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Verify coupon boundary logic, group crash reports by normalized signature, and compute automated Go/No-Go release gates.",
            "summary_zh": "实现优惠券叠加边界引擎、崩溃日志归一化去重聚类，以及发版前自动化质量门禁（Go/No-Go）判定。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Equivalence Partitioning & Boundary Value Analysis",
                    "topic_zh": "等价类划分与边界值测试设计",
                    "prompt_en": "An e-commerce coupon applies 20% off orders from $50 to $500 inclusive. How would you design the minimal high-signal test matrix using equivalence partitioning and boundary value analysis?",
                    "prompt_zh": "一张电商优惠券规则是“满 50 元至 500 元（含边界）享 8 折”。请用等价类划分和边界值分析设计一套最精简但覆盖率最高的测试用例集。",
                    "key_points": [
                        "Boundaries: 49.99, 50.00, 500.00, 500.01, plus 0 / negative / precision rounding",
                        "Invalid partitions (non-numeric, null, currency mismatch)",
                    ],
                    "follow_ups": ["Why do floating-point prices cause subtle bugs in discount assertions?"],
                },
                {
                    "id": "dq_2",
                    "topic": "High-Signal Bug Reports & Reproduction",
                    "topic_zh": "高质量缺陷报告与最小复现步骤",
                    "prompt_en": "What separates a bug report that gets fixed in 30 minutes from one that bounces back as 'Cannot Reproduce' for a week?",
                    "prompt_zh": "一份 30 分钟就能被开发修掉的 Bug 单，和一份扯皮一周被打回“无法复现”的 Bug 单，核心差距在哪几点？",
                    "key_points": [
                        "Deterministic minimal reproduction steps, expected vs actual behavior",
                        "Environment metadata, request ID / HAR / stack trace / DB state",
                        "Severity vs Priority distinction",
                    ],
                    "follow_ups": ["When should QA block a production release vs ship with a known P2 bug?"],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Coupon Eligibility & Cap Calculator",
                    "title_zh": "Part 1：优惠券门槛与封顶金额边界计算",
                    "prompt_markdown_en": """### Problem Statement
Given `subtotal_cents` (int), `min_spend_cents` (int), `percent_off` (int 0..100), and `max_discount_cents` (int >= 0), write `calculate_discount_cents(subtotal_cents, min_spend_cents, percent_off, max_discount_cents)` (JS/TS: `calculateDiscountCents`):
- If `subtotal_cents < min_spend_cents` or `subtotal_cents <= 0`, return `0`.
- Otherwise compute `raw = (subtotal_cents * percent_off) // 100` (integer floor division) and return `min(raw, max_discount_cents, subtotal_cents)`.""",
                    "prompt_markdown_zh": """### 题目要求
为避免浮点误差，所有金额以**分（cents）**整数表示。实现 `calculate_discount_cents(subtotal_cents, min_spend_cents, percent_off, max_discount_cents)`（JS/TS 为 `calculateDiscountCents`）：
- 若 `subtotal_cents < min_spend_cents` 或 `subtotal_cents <= 0`，返回 `0`；
- 否则计算 `raw = (subtotal_cents * percent_off) // 100`（向下取整），并返回 `min(raw, max_discount_cents, subtotal_cents)`。""",
                    "glossary_en": {"cents integer arithmetic": "Representing currency in integer minor units to prevent IEEE-754 rounding bugs."},
                    "glossary_zh": {"整数分运算": "用分作整数单位避免浮点精度丢失。"},
                    "reading_traps": ["Discount must never exceed subtotal_cents even if percent_off > 100"],
                    "entry_function": {"python": "calculate_discount_cents", "javascript": "calculateDiscountCents", "typescript": "calculateDiscountCents"},
                    "starter_code": {
                        "python": "def calculate_discount_cents(subtotal_cents: int, min_spend_cents: int, percent_off: int, max_discount_cents: int) -> int:\n    pass\n",
                        "javascript": "function calculateDiscountCents(subtotalCents, minSpendCents, percentOff, maxDiscountCents) {\n}\n",
                        "typescript": "function calculateDiscountCents(subtotalCents: number, minSpendCents: number, percentOff: number, maxDiscountCents: number): number {\n  return 0;\n}\n",
                    },
                    "reference_solution": {
                        "python": """def calculate_discount_cents(subtotal_cents: int, min_spend_cents: int, percent_off: int, max_discount_cents: int) -> int:
    if subtotal_cents <= 0 or subtotal_cents < min_spend_cents or percent_off <= 0 or max_discount_cents <= 0:
        return 0
    raw = (subtotal_cents * percent_off) // 100
    return min(raw, max_discount_cents, subtotal_cents)
""",
                        "javascript": """function calculateDiscountCents(subtotalCents, minSpendCents, percentOff, maxDiscountCents) {
  if (subtotalCents <= 0 || subtotalCents < minSpendCents || percentOff <= 0 || maxDiscountCents <= 0) return 0;
  const raw = Math.floor((subtotalCents * percentOff) / 100);
  return Math.min(raw, maxDiscountCents, subtotalCents);
}
""",
                        "typescript": """function calculateDiscountCents(subtotalCents: number, minSpendCents: number, percentOff: number, maxDiscountCents: number): number {
  if (subtotalCents <= 0 || subtotalCents < minSpendCents || percentOff <= 0 || maxDiscountCents <= 0) return 0;
  const raw = Math.floor((subtotalCents * percentOff) / 100);
  return Math.min(raw, maxDiscountCents, subtotalCents);
}
""",
                    },
                    "visible_tests": [
                        {"name": "capped_discount", "args": [10000, 5000, 25, 2000], "expected": 2000},
                        {"name": "below_min_spend", "args": [4999, 5000, 20, 2000], "expected": 0},
                    ],
                    "hidden_tests": [
                        {"name": "exact_min_spend_boundary", "args": [5000, 5000, 15, 2000], "expected": 750},
                    ],
                    "expected_complexity": {"time": "O(1)", "space": "O(1)"},
                    "hint_ladder": ["Check non-positive/threshold guards first, then integer floor division capped by `min(...)`."],
                    "hint_ladder_zh": ["先校验门槛与非正值边界，再做整数向下取整并与上限及原价取最小值。"],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Crash Report Signature Deduplication",
                    "title_zh": "Part 2：崩溃日志归一化签名聚类",
                    "prompt_markdown_en": """### Problem Statement
Crash logs contain dynamic numbers/IDs like `"NullPointer at line 42 for user 9912"`. Normalize each crash message by replacing every contiguous sequence of digits (`0-9+`) with `"<NUM>"`, trimming outer whitespace, and collapsing multiple spaces into a single space.

Write `group_crash_reports(messages)` (JS/TS: `groupCrashReports`) returning a dict mapping each normalized signature to its occurrence count.""",
                    "prompt_markdown_zh": """### 题目要求
崩溃日志包含动态数字/用户 ID（如 `"NullPointer at line 42 for user 9912"`）。将每条日志做归一化处理：把所有连续数字替换成 `"<NUM>"`，去掉首尾空格并把连续空白折叠为单个空格。

实现 `group_crash_reports(messages)`（JS/TS 为 `groupCrashReports`），返回 `{归一化签名: 出现次数}` 字典。""",
                    "glossary_en": {"signature normalization": "Masking variable IDs/timestamps so duplicate crashes aggregate under one root issue."},
                    "glossary_zh": {"签名归一化": "屏蔽动态数字和 ID，把相同根因的崩溃聚合到同一问题下。"},
                    "reading_traps": ["Replace contiguous digits as ONE `<NUM>` token, not per digit"],
                    "entry_function": {"python": "group_crash_reports", "javascript": "groupCrashReports", "typescript": "groupCrashReports"},
                    "starter_code": {
                        "python": "import re\n\ndef group_crash_reports(messages: list[str]) -> dict[str, int]:\n    pass\n",
                        "javascript": "function groupCrashReports(messages) {\n}\n",
                        "typescript": "function groupCrashReports(messages: string[]): Record<string, number> {\n  return {};\n}\n",
                    },
                    "reference_solution": {
                        "python": """import re

def group_crash_reports(messages: list[str]) -> dict[str, int]:
    counts: dict[str, int] = {}
    for msg in messages:
        sig = re.sub(r"\\d+", "<NUM>", msg)
        sig = re.sub(r"\\s+", " ", sig).strip()
        counts[sig] = counts.get(sig, 0) + 1
    return counts
""",
                        "javascript": """function groupCrashReports(messages) {
  const counts = {};
  for (const msg of messages) {
    const sig = msg.replace(/\\d+/g, "<NUM>").replace(/\\s+/g, " ").trim();
    counts[sig] = (counts[sig] || 0) + 1;
  }
  return counts;
}
""",
                        "typescript": """function groupCrashReports(messages: string[]): Record<string, number> {
  const counts: Record<string, number> = {};
  for (const msg of messages) {
    const sig = msg.replace(/\\d+/g, "<NUM>").replace(/\\s+/g, " ").trim();
    counts[sig] = (counts[sig] || 0) + 1;
  }
  return counts;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "normalizes_ids_and_whitespace",
                            "args": [["Timeout after 300ms on   req 12", "Timeout after 500ms on req 999"]],
                            "expected": {"Timeout after <NUM>ms on req <NUM>": 2},
                        }
                    ],
                    "hidden_tests": [
                        {"name": "empty_messages", "args": [[]], "expected": {}},
                    ],
                    "expected_complexity": {"time": "O(L)", "space": "O(L)"},
                    "hint_ladder": ["Use regex `\\d+ -> '<NUM>'` followed by `\\s+ -> ' '` and `.strip()`."],
                    "hint_ladder_zh": ["先后用正则替换连续数字 `\\d+` 为 `<NUM>` 和连续空白 `\\s+` 为单空格，再计数。"],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Automated Release Gate Evaluator",
                    "title_zh": "Part 3：发版自动化质量门禁（Go/No-Go）引擎",
                    "prompt_markdown_en": """### Problem Statement
Write `evaluate_release_gate(bugs, test_pass_rate, coverage_pct)` (JS/TS: `evaluateReleaseGate`):
- `bugs` is a list of dicts `{"id": str, "severity": "P0"|"P1"|"P2", "status": "open"|"fixed"|"wontfix"}`.
- Release is **BLOCKED** if ANY of these trigger (collect all triggered reason codes sorted alphabetically):
  - `"OPEN_P0"` if any bug has `severity == "P0"` and `status == "open"`
  - `"TOO_MANY_P1"` if count of `open` `P1` bugs `> 2`
  - `"LOW_PASS_RATE"` if `test_pass_rate < 98.0`
  - `"LOW_COVERAGE"` if `coverage_pct < 80.0`
- Return `{"approved": len(reasons) == 0, "reasons": reasons}`.""",
                    "prompt_markdown_zh": """### 题目要求
实现 `evaluate_release_gate(bugs, test_pass_rate, coverage_pct)`（JS/TS 为 `evaluateReleaseGate`）：
- `bugs` 中每条包含 `{"id", "severity": "P0"|"P1"|"P2", "status": "open"|"fixed"|"wontfix"}`。
- 触发以下任意条件则阻断发版（收集所有命中的阻断码并按字母排序）：
  - 存在未修复（`open`）的 `P0` → `"OPEN_P0"`
  - 未修复的 `P1` 数量 `> 2` → `"TOO_MANY_P1"`
  - `test_pass_rate < 98.0` → `"LOW_PASS_RATE"`
  - `coverage_pct < 80.0` → `"LOW_COVERAGE"`
- 返回 `{"approved": reasons 为空, "reasons": reasons}`。""",
                    "glossary_en": {"release gate": "Automated go/no-go quality criteria evaluated before promoting a build to production."},
                    "glossary_zh": {"质量门禁": "代码合入或发版前必须满足的自动化准入规则。"},
                    "reading_traps": ["Only status == 'open' counts; fixed/wontfix bugs do not block", "2 open P1s are allowed; strictly > 2 blocks"],
                    "entry_function": {"python": "evaluate_release_gate", "javascript": "evaluateReleaseGate", "typescript": "evaluateReleaseGate"},
                    "starter_code": {
                        "python": "def evaluate_release_gate(bugs: list[dict], test_pass_rate: float, coverage_pct: float) -> dict:\n    pass\n",
                        "javascript": "function evaluateReleaseGate(bugs, testPassRate, coveragePct) {\n}\n",
                        "typescript": "function evaluateReleaseGate(bugs: any[], testPassRate: number, coveragePct: number): { approved: boolean; reasons: string[] } {\n  return { approved: false, reasons: [] };\n}\n",
                    },
                    "reference_solution": {
                        "python": """def evaluate_release_gate(bugs: list[dict], test_pass_rate: float, coverage_pct: float) -> dict:
    reasons = []
    open_p0 = sum(1 for b in bugs if b.get("severity") == "P0" and b.get("status") == "open")
    open_p1 = sum(1 for b in bugs if b.get("severity") == "P1" and b.get("status") == "open")
    if open_p0 > 0:
        reasons.append("OPEN_P0")
    if open_p1 > 2:
        reasons.append("TOO_MANY_P1")
    if test_pass_rate < 98.0:
        reasons.append("LOW_PASS_RATE")
    if coverage_pct < 80.0:
        reasons.append("LOW_COVERAGE")
    reasons.sort()
    return {"approved": len(reasons) == 0, "reasons": reasons}
""",
                        "javascript": """function evaluateReleaseGate(bugs, testPassRate, coveragePct) {
  const reasons = [];
  const openP0 = bugs.filter((b) => b.severity === "P0" && b.status === "open").length;
  const openP1 = bugs.filter((b) => b.severity === "P1" && b.status === "open").length;
  if (openP0 > 0) reasons.push("OPEN_P0");
  if (openP1 > 2) reasons.push("TOO_MANY_P1");
  if (testPassRate < 98.0) reasons.push("LOW_PASS_RATE");
  if (coveragePct < 80.0) reasons.push("LOW_COVERAGE");
  reasons.sort();
  return { approved: reasons.length === 0, reasons };
}
""",
                        "typescript": """function evaluateReleaseGate(bugs: any[], testPassRate: number, coveragePct: number): { approved: boolean; reasons: string[] } {
  const reasons: string[] = [];
  const openP0 = bugs.filter((b) => b.severity === "P0" && b.status === "open").length;
  const openP1 = bugs.filter((b) => b.severity === "P1" && b.status === "open").length;
  if (openP0 > 0) reasons.push("OPEN_P0");
  if (openP1 > 2) reasons.push("TOO_MANY_P1");
  if (testPassRate < 98.0) reasons.push("LOW_PASS_RATE");
  if (coveragePct < 80.0) reasons.push("LOW_COVERAGE");
  reasons.sort();
  return { approved: reasons.length === 0, reasons };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "blocked_by_open_p0_and_coverage",
                            "args": [[{"id": "b1", "severity": "P0", "status": "open"}, {"id": "b2", "severity": "P1", "status": "fixed"}], 99.5, 75.0],
                            "expected": {"approved": False, "reasons": ["LOW_COVERAGE", "OPEN_P0"]},
                        }
                    ],
                    "hidden_tests": [
                        {
                            "name": "two_open_p1_approved",
                            "args": [[{"id": "b1", "severity": "P1", "status": "open"}, {"id": "b2", "severity": "P1", "status": "open"}], 98.0, 80.0],
                            "expected": {"approved": True, "reasons": []},
                        }
                    ],
                    "expected_complexity": {"time": "O(B)", "space": "O(1)"},
                    "hint_ladder": ["Count only bugs with `status == 'open'` for P0 and P1."],
                    "hint_ladder_zh": ["仅统计 `status == 'open'` 的缺陷，检查完 4 个阈值后对阻断码排序即可。"],
                },
            ],
        },
    },

    # =========================================================================
    # ML/AI 1 (Mid): Document Chunking, Cosine Top-K Retrieval & RAG Evaluator
    # =========================================================================
    {
        "slug": "ml-rag-retrieval-mid",
        "title": "RAG Chunking, Cosine Top-K Search & Retrieval Evaluator",
        "domain": "ml_ai",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "RAG Chunking, Cosine Top-K Search & Retrieval Evaluator",
            "title_zh": "RAG 文档切片、余弦相似度 Top-K 检索与召回评估",
            "domain": "ml_ai",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Implement core LLM/RAG infrastructure in pure Python: sliding-window word chunking, cosine similarity Top-K search, and Recall@K / MRR evaluation.",
            "summary_zh": "用纯 Python 实现 LLM/RAG 核心检索链路：带重叠窗口的文档切片、余弦相似度 Top-K 向量检索以及 Recall@K 与 MRR 检索质量评估。",
            "supported_languages": ["python"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Diagnosing RAG Hallucinations: Retrieval vs Generation",
                    "topic_zh": "RAG 幻觉定位：检索召回不足 vs 生成不忠实",
                    "prompt_en": "Users report your enterprise RAG chatbot frequently hallucinates incorrect policy numbers. How do you separate retrieval failures from LLM generation failures, and what targeted fixes apply to each?",
                    "prompt_zh": "用户反馈企业知识库 RAG 问答经常编造错误的制度条款。你如何拆解判断问题出在“检索没召回”还是“大模型生成幻觉”？两边分别怎么优化？",
                    "key_points": [
                        "Evaluate retrieval independently (Recall@K, MRR, NDCG) vs faithfulness/groundedness on retrieved context",
                        "Retrieval fixes: hybrid BM25 + dense vector search, cross-encoder reranking, better chunking/metadata",
                        "Generation fixes: strict citation prompting, abstention policy when context lacks answer",
                    ],
                    "follow_ups": ["Why can pure dense embeddings miss exact error codes or SKU numbers compared to BM25?"],
                },
                {
                    "id": "dq_2",
                    "topic": "LLM Serving Latency & Throughput Optimization",
                    "topic_zh": "大模型在线推理延迟（TTFT / TPOT）与吞吐优化",
                    "prompt_en": "Your self-hosted LLM service hits 4-second Time-To-First-Token (TTFT) under peak concurrency. Explain the difference between prefill and decode phases, and how continuous batching, KV caching, and quantization improve latency and throughput.",
                    "prompt_zh": "自托管大模型服务在高峰期首字延迟（TTFT）飙到 4 秒。请解释 Prefill 与 Decode 两个阶段的性能瓶颈差异，以及 Continuous Batching、KV Cache 复用和量化如何优化延迟与吞吐？",
                    "key_points": [
                        "Prefill is compute-bound (prompt length drives TTFT); decode is memory-bandwidth-bound (TPOT)",
                        "Prefix KV caching avoids recomputing shared system prompts; PagedAttention reduces memory fragmentation",
                        "Continuous batching prevents short requests from waiting behind long generations; FP8/INT4 cuts memory bandwidth",
                    ],
                    "follow_ups": ["What quality risks should you benchmark after applying 4-bit quantization?"],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Overlapping Word-Boundary Text Chunker",
                    "title_zh": "Part 1：带重叠滑动窗口的文本切片器",
                    "prompt_markdown_en": """### Problem Statement
Write `chunk_text(text, chunk_size, overlap)` in pure Python:
- Split `text` on whitespace into words (`words = text.split()`). If empty, return `[]`.
- Produce chunks of up to `chunk_size` words, advancing the window start by `step = chunk_size - overlap` each time (`0 <= overlap < chunk_size`).
- Join words in each chunk with a single space `" "`.
- Stop as soon as a chunk reaches the end of `words` (do **not** emit redundant trailing sub-chunks fully covered by the previous chunk!).""",
                    "prompt_markdown_zh": """### 题目要求
实现纯 Python 文本切片函数 `chunk_text(text, chunk_size, overlap)`：
- 先按空白切分为词列表（`words = text.split()`），若为空直接返回 `[]`。
- 每片最多包含 `chunk_size` 个词，每次窗口起点步进 `step = chunk_size - overlap`（保证 `0 <= overlap < chunk_size`），切片内词用单个空格拼接。
- **防冗余末尾切片**：一旦某一片已经覆盖到词列表末尾，立刻停止，不要继续切出已被前一片完全包含的残片！""",
                    "glossary_en": {"chunk overlap": "Shared context tokens repeated between adjacent chunks so sentences crossing boundaries aren't severed."},
                    "glossary_zh": {"切片重叠 (Overlap)": "相邻文本块之间保留的共享词数，防止关键信息刚好被切在边界处。"},
                    "reading_traps": ["Stop immediately when start + chunk_size >= len(words) to avoid redundant trailing tail chunks"],
                    "entry_function": {"python": "chunk_text"},
                    "starter_code": {"python": "def chunk_text(text: str, chunk_size: int, overlap: int) -> list[str]:\n    pass\n"},
                    "reference_solution": {
                        "python": """def chunk_text(text: str, chunk_size: int, overlap: int) -> list[str]:
    words = text.split()
    if not words or chunk_size <= 0 or overlap < 0 or overlap >= chunk_size:
        return []
    step = chunk_size - overlap
    chunks = []
    start = 0
    n = len(words)
    while start < n:
        end = min(start + chunk_size, n)
        chunks.append(" ".join(words[start:end]))
        if end == n:
            break
        start += step
    return chunks
"""
                    },
                    "visible_tests": [
                        {"name": "sliding_overlap_no_redundant_tail", "args": ["a b c d e f", 4, 2], "expected": ["a b c d", "c d e f"]},
                    ],
                    "hidden_tests": [
                        {"name": "shorter_than_chunk_size", "args": ["hello world", 5, 1], "expected": ["hello world"]},
                        {"name": "empty_whitespace", "args": ["   ", 3, 1], "expected": []},
                    ],
                    "expected_complexity": {"time": "O(W)", "space": "O(W)"},
                    "hint_ladder": ["Advance `start += chunk_size - overlap` and `break` immediately once `end == len(words)`."],
                    "hint_ladder_zh": ["每次步进 `chunk_size - overlap`，一旦 `end == len(words)` 立刻 `break` 避免尾部冗余切片。"],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Cosine Similarity Top-K Vector Search",
                    "title_zh": "Part 2：余弦相似度 Top-K 向量检索",
                    "prompt_markdown_en": """### Problem Statement
Given a `query_vec` (`list[float]`), a list of documents `docs` (`[{"id": str, "vec": list[float]}]`), and integer `k`, write `search_top_k(query_vec, docs, k)`:
- Compute cosine similarity: `dot(a, b) / (norm(a) * norm(b))`. If either vector has zero L2 norm, treat similarity as `0.0`.
- Sort descending by similarity, tie-breaking by `id ASC`.
- Return the top `k` items as `[{"id": doc_id, "score": round(sim, 4)}]`.""",
                    "prompt_markdown_zh": """### 题目要求
给定查询向量 `query_vec`（`list[float]`）、文档向量列表 `docs`（`[{"id": str, "vec": list[float]}]`）以及正整数 `k`，实现 `search_top_k(query_vec, docs, k)`：
- 计算余弦相似度 `dot(a, b) / (norm(a) * norm(b))`；若任意向量 L2 范数为 0，相似度视为 `0.0`（不可除零报错）。
- 按相似度降序排列，平局按 `id` 字母序升序打破。
- 返回前 `k` 条结果：`[{"id": doc_id, "score": round(sim, 4)}]`。""",
                    "glossary_en": {"cosine similarity": "Inner product divided by the product of L2 magnitudes, measuring directional alignment in [-1, 1]."},
                    "glossary_zh": {"余弦相似度": "衡量两个向量夹角方向一致性的指标，取值范围 [-1, 1]。"},
                    "reading_traps": ["Guard against zero-norm vectors (division by zero)", "Deterministic tie-break by id ASC"],
                    "entry_function": {"python": "search_top_k"},
                    "starter_code": {"python": "import math\n\ndef search_top_k(query_vec: list[float], docs: list[dict], k: int) -> list[dict]:\n    pass\n"},
                    "reference_solution": {
                        "python": """import math

def search_top_k(query_vec: list[float], docs: list[dict], k: int) -> list[dict]:
    if k <= 0 or not docs:
        return []
    q_norm = math.sqrt(sum(x * x for x in query_vec))
    scored = []
    for doc in docs:
        v = doc["vec"]
        v_norm = math.sqrt(sum(x * x for x in v))
        if q_norm == 0.0 or v_norm == 0.0:
            sim = 0.0
        else:
            dot = sum(a * b for a, b in zip(query_vec, v))
            sim = dot / (q_norm * v_norm)
        scored.append((sim, doc["id"]))
    scored.sort(key=lambda item: (-item[0], item[1]))
    return [{"id": doc_id, "score": round(sim, 4)} for sim, doc_id in scored[:k]]
"""
                    },
                    "visible_tests": [
                        {
                            "name": "ranks_by_cosine_with_zero_vec_safe",
                            "args": [[1.0, 0.0], [{"id": "d1", "vec": [0.0, 1.0]}, {"id": "d2", "vec": [2.0, 0.0]}, {"id": "d3", "vec": [0.0, 0.0]}], 2],
                            "expected": [{"id": "d2", "score": 1.0}, {"id": "d1", "score": 0.0}],
                        }
                    ],
                    "hidden_tests": [
                        {"name": "tie_break_alphabetical", "args": [[1.0, 1.0], [{"id": "b", "vec": [2.0, 2.0]}, {"id": "a", "vec": [1.0, 1.0]}], 2], "expected": [{"id": "a", "score": 1.0}, {"id": "b", "score": 1.0}]},
                    ],
                    "expected_complexity": {"time": "O(N * D + N log N)", "space": "O(N)"},
                    "hint_ladder": ["Precompute `q_norm` once outside the loop and guard `if q_norm == 0 or v_norm == 0`."],
                    "hint_ladder_zh": ["循环外先算一次 `q_norm`，对零向量保护返回 `0.0`，排序键用 `(-sim, doc_id)`。"],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Recall@K & Mean Reciprocal Rank (MRR)",
                    "title_zh": "Part 3：计算检索指标 Recall@K 与 MRR",
                    "prompt_markdown_en": """### Problem Statement
Given evaluation queries `eval_cases` where each item is `{"retrieved": [doc_id, ...], "relevant": [doc_id, ...]}` and cutoff `k`, write `evaluate_retrieval(eval_cases, k)` returning `{"recall_at_k": float, "mrr": float}` rounded to 4 decimals:
- Only consider the top `k` items of `retrieved` (`top_k = retrieved[:k]`).
- For each query with non-empty `relevant`:
  - `recall = len(set(top_k) & set(relevant)) / len(set(relevant))`
  - `rr = 1 / rank` (1-indexed) of the **first** relevant document appearing in `top_k` (`0.0` if none).
- Average both metrics across all valid queries (return `{"recall_at_k": 0.0, "mrr": 0.0}` if none).""",
                    "prompt_markdown_zh": """### 题目要求
给定评测集 `eval_cases`（每项为 `{"retrieved": 检索返回ID列表, "relevant": 标准相关ID列表}`）与截断数 `k`，实现 `evaluate_retrieval(eval_cases, k)`，返回保留 4 位小数的 `{"recall_at_k": float, "mrr": float}`：
- 每条查询仅截取 `top_k = retrieved[:k]`：
  - `recall = 命中相关数 / 去重相关总数`
  - `rr = 1 / rank`（从 1 开始计数），取 `top_k` 中**首个**命中相关文档的倒数排名（未命中则为 `0.0`）。
- 对所有 `relevant` 非空的查询取均值（若无有效查询返回全 `0.0`）。""",
                    "glossary_en": {"MRR": "Mean Reciprocal Rank — rewards placing the first relevant result as close to rank 1 as possible."},
                    "glossary_zh": {"MRR（平均倒数排名）": "重点衡量首个相关结果排得够不够靠前的核心检索指标。"},
                    "reading_traps": ["1-indexed rank for MRR (rank 1 -> 1.0, rank 2 -> 0.5)", "Deduplicate top_k and relevant when computing Recall@K"],
                    "entry_function": {"python": "evaluate_retrieval"},
                    "starter_code": {"python": "def evaluate_retrieval(eval_cases: list[dict], k: int) -> dict[str, float]:\n    pass\n"},
                    "reference_solution": {
                        "python": """def evaluate_retrieval(eval_cases: list[dict], k: int) -> dict[str, float]:
    recalls = []
    rrs = []
    for case in eval_cases:
        rel = set(case.get("relevant") or [])
        if not rel:
            continue
        top_k = (case.get("retrieved") or [])[:k]
        recalls.append(len(set(top_k) & rel) / len(rel))
        rr = 0.0
        for idx, doc_id in enumerate(top_k, 1):
            if doc_id in rel:
                rr = 1.0 / idx
                break
        rrs.append(rr)
    if not recalls:
        return {"recall_at_k": 0.0, "mrr": 0.0}
    return {
        "recall_at_k": round(sum(recalls) / len(recalls), 4),
        "mrr": round(sum(rrs) / len(rrs), 4),
    }
"""
                    },
                    "visible_tests": [
                        {
                            "name": "two_queries_recall_and_mrr",
                            "args": [[
                                {"retrieved": ["d1", "d2", "d3"], "relevant": ["d2", "d4"]},
                                {"retrieved": ["d5", "d6", "d7"], "relevant": ["d5"]},
                            ], 2],
                            "expected": {"recall_at_k": 0.75, "mrr": 0.75},
                        }
                    ],
                    "hidden_tests": [
                        {"name": "no_hits_returns_zero", "args": [[{"retrieved": ["a", "b"], "relevant": ["z"]}], 2], "expected": {"recall_at_k": 0.0, "mrr": 0.0}},
                    ],
                    "expected_complexity": {"time": "O(Q * (K + R))", "space": "O(K + R)"},
                    "hint_ladder": ["Loop over `enumerate(top_k, 1)` and break at the very first `doc_id in rel` for MRR."],
                    "hint_ladder_zh": ["用 `enumerate(top_k, 1)` 找第一个命中的相关文档即跳出算 `1.0 / idx`，并用集合交集算 Recall@K。"],
                },
            ],
        },
    },

    # =========================================================================
    # ML/AI 2 (Senior): Classification Metrics, Threshold Tuning & PSI Drift
    # =========================================================================
    {
        "slug": "ml-model-metrics-senior",
        "title": "Classifier Metrics, Threshold Tuning & Feature Drift Monitor",
        "domain": "ml_ai",
        "level": "senior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Classifier Metrics, Threshold Tuning & Feature Drift Monitor",
            "title_zh": "分类模型指标、业务约束阈值寻优与 PSI 特征漂移监控",
            "domain": "ml_ai",
            "level": "senior",
            "template_type": "standard_60",
            "summary_en": "Compute binary classification metrics, find optimal F1 decision thresholds under precision constraints, and monitor production feature drift via PSI.",
            "summary_zh": "用纯 Python 实现二分类混淆矩阵与 F1 计算、高精度约束下的最优分类阈值寻优，以及线上特征分布漂移（PSI）监控引擎。",
            "supported_languages": ["python"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Imbalanced Classification (0.1% Fraud) Evaluation",
                    "topic_zh": "极度不平衡样本（0.1% 欺诈）的模型评估陷阱",
                    "prompt_en": "A fraud classifier achieves 99.9% accuracy and 0.96 ROC-AUC on a dataset with 0.1% positive rate, yet operations is overwhelmed by false alerts. Why can high ROC-AUC still mislead on rare events, and why is PR-AUC / Precision@Recall better?",
                    "prompt_zh": "一个反欺诈模型在 0.1% 正样本的数据集上准确率 99.9%、ROC-AUC 达到 0.96，上线后审核团队却被海量误报淹没。为什么极度不平衡场景下 ROC-AUC 会产生误导？为何更推荐 PR-AUC 和指定召回率下的精确率？",
                    "key_points": [
                        "FPR = FP / (FP + TN) stays tiny when TN is huge even if FP >> TP, inflating ROC-AUC",
                        "Precision = TP / (TP + FP) directly reflects alert quality and operational review cost",
                        "Cost-sensitive thresholding + calibrated probabilities",
                    ],
                    "follow_ups": ["What is probability calibration (Platt scaling / isotonic regression) and when do you need it?"],
                },
                {
                    "id": "dq_2",
                    "topic": "Training-Serving Skew & Target Leakage",
                    "topic_zh": "训练-线上特征不一致（Skew）与目标数据泄露防范",
                    "prompt_en": "Your offline model gets 0.91 F1 in cross-validation, then collapses to 0.54 in production on day one. Walk through the most common causes of target leakage and training-serving skew, and how feature stores prevent them.",
                    "prompt_zh": "离线交叉验证 F1 高达 0.91，上线第一天直接跌到 0.54。请分析最常见的目标泄露（Target Leakage）与训练-线上特征不一致（Training-Serving Skew）成因，以及 Feature Store 如何解决？",
                    "key_points": [
                        "Leakage: computing scalers/imputers before train/val split, using post-outcome timestamps or random split on time-series data",
                        "Skew: divergent offline SQL vs online Python/Java feature transformations, missing defaults",
                        "Point-in-time joins + shared feature definitions + online feature logging",
                    ],
                    "follow_ups": ["How do you detect silent covariate shift in production when ground-truth labels arrive 30 days late?"],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Binary Classification Metrics",
                    "title_zh": "Part 1：二分类混淆矩阵与 Precision / Recall / F1",
                    "prompt_markdown_en": """### Problem Statement
Given `y_true` (`list[int]`, 0 or 1) and `y_pred` (`list[int]`, 0 or 1) of equal length, write `compute_metrics(y_true, y_pred)` returning `{"tp": int, "fp": int, "fn": int, "tn": int, "precision": float, "recall": float, "f1": float}` with rates rounded to 4 decimals (return `0.0` safely whenever a denominator is 0).""",
                    "prompt_markdown_zh": """### 题目要求
给定等长的真实标签 `y_true` 与预测标签 `y_pred`（元素为 0 或 1），实现 `compute_metrics(y_true, y_pred)`，返回 `{"tp", "fp", "fn", "tn", "precision", "recall", "f1"}`（三个浮点指标保留 4 位小数，分母为 0 时安全返回 `0.0`）。""",
                    "glossary_en": {"F1 score": "Harmonic mean of precision and recall: 2 * P * R / (P + R)."},
                    "glossary_zh": {"F1 分数": "精确率与召回率的调和平均数：`2 * P * R / (P + R)`。"},
                    "reading_traps": ["Guard division by zero for precision, recall, and F1"],
                    "entry_function": {"python": "compute_metrics"},
                    "starter_code": {"python": "def compute_metrics(y_true: list[int], y_pred: list[int]) -> dict:\n    pass\n"},
                    "reference_solution": {
                        "python": """def compute_metrics(y_true: list[int], y_pred: list[int]) -> dict:
    tp = fp = fn = tn = 0
    for yt, yp in zip(y_true, y_pred):
        if yt == 1 and yp == 1:
            tp += 1
        elif yt == 0 and yp == 1:
            fp += 1
        elif yt == 1 and yp == 0:
            fn += 1
        else:
            tn += 1
    precision = tp / (tp + fp) if (tp + fp) else 0.0
    recall = tp / (tp + fn) if (tp + fn) else 0.0
    f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0
    return {
        "tp": tp, "fp": fp, "fn": fn, "tn": tn,
        "precision": round(precision, 4),
        "recall": round(recall, 4),
        "f1": round(f1, 4),
    }
"""
                    },
                    "visible_tests": [
                        {
                            "name": "basic_binary_metrics",
                            "args": [[1, 1, 0, 0, 1], [1, 0, 1, 0, 1]],
                            "expected": {"tp": 2, "fp": 1, "fn": 1, "tn": 1, "precision": 0.6667, "recall": 0.6667, "f1": 0.6667},
                        }
                    ],
                    "hidden_tests": [
                        {"name": "all_zero_predictions_safe", "args": [[1, 0], [0, 0]], "expected": {"tp": 0, "fp": 0, "fn": 1, "tn": 1, "precision": 0.0, "recall": 0.0, "f1": 0.0}},
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(1)"},
                    "hint_ladder": ["Compute `tp, fp, fn, tn` in one pass and guard every denominator before dividing."],
                    "hint_ladder_zh": ["单次遍历统计 tp/fp/fn/tn，计算三个指标前各自判零防除零异常。"],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Constrained Optimal Decision Threshold",
                    "title_zh": "Part 2：精确率约束下的最优分类阈值寻优",
                    "prompt_markdown_en": """### Problem Statement
Given `y_true` (`0`/`1`), predicted probabilities `probs` (`float` in `[0, 1]`), and `min_precision` (`float`), evaluate every distinct probability value in `probs` as a candidate threshold `t` (predict `1` iff `p >= t`).

Write `find_best_threshold(y_true, probs, min_precision)` returning `{"threshold": t, "f1": round(f1, 4)}`:
- Only consider thresholds achieving `precision >= min_precision`.
- Maximize **F1**; break ties by choosing the **higher threshold** (fewer false positives).
- If no threshold satisfies `min_precision`, return `{"threshold": None, "f1": 0.0}`.""",
                    "prompt_markdown_zh": """### 题目要求
给定真实标签 `y_true`、模型输出概率 `probs` 以及最低精确率要求 `min_precision`，将 `probs` 中每个不同概率值作为候选阈值 `t`（规则：`p >= t` 预测为正类 `1`）：

实现 `find_best_threshold(y_true, probs, min_precision)`，返回 `{"threshold": t, "f1": round(f1, 4)}`：
- 只考虑满足 `precision >= min_precision` 的候选阈值；
- 选择 **F1 最大**的阈值；若 F1 并列，选**更高的阈值**（更保守、误报更少）；
- 若无任何阈值满足要求，返回 `{"threshold": None, "f1": 0.0}`。""",
                    "glossary_en": {"operating point": "Chosen probability threshold balancing business precision vs recall trade-offs."},
                    "glossary_zh": {"业务工作点 (Operating Point)": "兼顾误报成本与召回覆盖的决策概率阈值。"},
                    "reading_traps": ["Sort descending by probability to evaluate thresholds in O(N log N) instead of O(N^2), processing all equal probabilities together!"],
                    "entry_function": {"python": "find_best_threshold"},
                    "starter_code": {"python": "def find_best_threshold(y_true: list[int], probs: list[float], min_precision: float) -> dict:\n    pass\n"},
                    "reference_solution": {
                        "python": """def find_best_threshold(y_true: list[int], probs: list[float], min_precision: float) -> dict:
    total_pos = sum(y_true)
    if not probs or total_pos == 0:
        return {"threshold": None, "f1": 0.0}
    pairs = sorted(zip(probs, y_true), key=lambda x: -x[0])
    tp = fp = 0
    best_t = None
    best_f1 = -1.0
    n = len(pairs)
    i = 0
    while i < n:
        t = pairs[i][0]
        while i < n and pairs[i][0] == t:
            if pairs[i][1] == 1:
                tp += 1
            else:
                fp += 1
            i += 1
        precision = tp / (tp + fp)
        if precision >= min_precision:
            recall = tp / total_pos
            f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0
            if f1 > best_f1 or (abs(f1 - best_f1) < 1e-12 and (best_t is None or t > best_t)):
                best_f1 = f1
                best_t = t
    if best_t is None:
        return {"threshold": None, "f1": 0.0}
    return {"threshold": best_t, "f1": round(best_f1, 4)}
"""
                    },
                    "visible_tests": [
                        {
                            "name": "picks_highest_f1_meeting_precision",
                            "args": [[1, 1, 0, 1, 0], [0.9, 0.8, 0.7, 0.6, 0.2], 0.75],
                            "expected": {"threshold": 0.6, "f1": 0.8571},
                        }
                    ],
                    "hidden_tests": [
                        {"name": "no_threshold_meets_precision", "args": [[0, 1], [0.9, 0.5], 0.9], "expected": {"threshold": None, "f1": 0.0}},
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": ["Sort `(prob, y_true)` descending and accumulate `tp`/`fp` in groups of identical probabilities."],
                    "hint_ladder_zh": ["按概率降序排列后一边扫描一边累加 `tp`/`fp`，相同概率值的样本需合并在同一批次更新后再算指标。"],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Population Stability Index (PSI) Drift Monitor",
                    "title_zh": "Part 3：基于 PSI 的线上特征分布漂移检测",
                    "prompt_markdown_en": """### Problem Statement
Given training bucket proportions `expected_dist` and production bucket proportions `actual_dist` (equal-length lists of non-negative floats summing to ~1.0), write `compute_psi(expected_dist, actual_dist)`:
- Clamp every proportion `p` to `max(p, 1e-6)` to avoid `log(0)` or division by zero.
- Compute `psi = sum((a - e) * math.log(a / e) for e, a in zip(exp_clamped, act_clamped))`.
- Classify status: `"stable"` if `psi < 0.1`, `"warning"` if `0.1 <= psi < 0.25`, else `"drift"`.
- Return `{"psi": round(psi, 4), "status": status}`.""",
                    "prompt_markdown_zh": """### 题目要求
给定训练集分箱占比 `expected_dist` 与线上推理分箱占比 `actual_dist`（等长非负浮点列表），实现 `compute_psi(expected_dist, actual_dist)`：
- 对每个占比做下界平滑 `max(p, 1e-6)` 防止 `log(0)` 与除零；
- 计算 `psi = sum((a - e) * math.log(a / e))`；
- 分级规则：`psi < 0.1` → `"stable"`，`0.1 <= psi < 0.25` → `"warning"`，`>= 0.25` → `"drift"`；
- 返回 `{"psi": round(psi, 4), "status": status}`。""",
                    "glossary_en": {"PSI": "Population Stability Index — symmetric KL-divergence metric quantifying feature distribution shift."},
                    "glossary_zh": {"PSI（群体稳定性指标）": "衡量线上特征分布相对训练集是否发生显著漂移的经典风控与 ML 监控指标。"},
                    "reading_traps": ["Clamp both e and a to max(p, 1e-6) BEFORE computing (a - e) * log(a / e)"],
                    "entry_function": {"python": "compute_psi"},
                    "starter_code": {"python": "import math\n\ndef compute_psi(expected_dist: list[float], actual_dist: list[float]) -> dict:\n    pass\n"},
                    "reference_solution": {
                        "python": """import math

def compute_psi(expected_dist: list[float], actual_dist: list[float]) -> dict:
    psi = 0.0
    for e_raw, a_raw in zip(expected_dist, actual_dist):
        e = max(float(e_raw), 1e-6)
        a = max(float(a_raw), 1e-6)
        psi += (a - e) * math.log(a / e)
    status = "stable" if psi < 0.1 else ("warning" if psi < 0.25 else "drift")
    return {"psi": round(psi, 4), "status": status}
"""
                    },
                    "visible_tests": [
                        {"name": "identical_distribution_stable", "args": [[0.25, 0.25, 0.25, 0.25], [0.25, 0.25, 0.25, 0.25]], "expected": {"psi": 0.0, "status": "stable"}},
                        {"name": "severe_shift_drift", "args": [[0.5, 0.3, 0.2], [0.1, 0.2, 0.7]], "expected": {"psi": 1.3107, "status": "drift"}},
                    ],
                    "hidden_tests": [
                        {"name": "zero_bucket_clamped_safely", "args": [[0.5, 0.5], [1.0, 0.0]], "expected": {"psi": 6.9077, "status": "drift"}},
                    ],
                    "expected_complexity": {"time": "O(B)", "space": "O(1)"},
                    "hint_ladder": ["Clamp both `e` and `a` with `max(..., 1e-6)` and accumulate `(a - e) * math.log(a / e)`."],
                    "hint_ladder_zh": ["先对每个分箱占比用 `max(..., 1e-6)` 平滑，再累加 `(a - e) * math.log(a / e)` 并按 0.1 / 0.25 阈值分级。"],
                },
            ],
        },
    },
]
