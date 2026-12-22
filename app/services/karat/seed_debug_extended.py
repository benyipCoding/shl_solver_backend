"""Debug & Modify starter-code variants for all 6 Data / QA / ML-AI Karat seed question sets."""
from __future__ import annotations

from typing import Any

DEBUG_VARIANTS_EXTENDED: dict[str, dict[int, dict[str, Any]]] = {
    # =========================================================================
    # 1. data-ecommerce-sql-mid (sql — Parts 1, 2, 3)
    # =========================================================================
    "data-ecommerce-sql-mid": {
        1: {
            "debug_task_note_en": (
                "An existing SQLite net-revenue query is pre-loaded in the editor, but it contains subtle "
                "filtering and aggregation flaws. Read the query, run Sample Tests to inspect the mismatched "
                "totals, explain the root causes aloud, and fix the SQL."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一条初版 SQLite 净营收统计查询，但存在隐蔽的过滤与聚合缺陷。"
                "请先阅读 SQL 并运行样例测试定位数值偏差，口头说明根因后再完成修复。"
            ),
            "debug_bugs_rubric": [
                "Missing WHERE o.status = 'completed' filter, causing cancelled orders to be included in category net revenue.",
                "Directly LEFT JOINs orders to refunds without pre-aggregating refunds per order_id in a CTE/subquery, causing one-to-many fan-out double-counting of orders.amount when an order has multiple partial refunds.",
            ],
            "debug_starter_code": {
                "sql": (
                    "SELECT\n"
                    "    o.category,\n"
                    "    ROUND(SUM(o.amount) - COALESCE(SUM(r.refund_amount), 0), 2) AS net_revenue\n"
                    "FROM orders o\n"
                    "LEFT JOIN refunds r ON o.order_id = r.order_id\n"
                    "GROUP BY o.category\n"
                    "ORDER BY net_revenue DESC, o.category ASC;\n"
                ),
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing regional top-customers SQL query is pre-loaded in the editor with subtle "
                "window-function and join flaws. Inspect the query, run Sample Tests to diagnose why the "
                "rankings are wrong, talk through the root causes, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一条初版区域高消费客户排名查询，但存在隐蔽的关联与窗口函数缺陷。"
                "请先阅读查询并运行样例测试定位排名错误，口头分析根因后再完成修复。"
            ),
            "debug_bugs_rubric": [
                "Missing o.status = 'completed' predicate on the orders join, allowing cancelled orders to inflate customer spend.",
                "Directly LEFT JOINs orders to refunds without pre-aggregating refunds by order_id, causing fan-out double-counting on orders with multiple partial refunds.",
                "Uses RANK() OVER (PARTITION BY region ORDER BY net_spend DESC) instead of ROW_NUMBER() with deterministic user_id ASC tie-breaking, producing duplicate rank 1 rows on ties.",
            ],
            "debug_starter_code": {
                "sql": (
                    "WITH user_spend AS (\n"
                    "    SELECT\n"
                    "        u.user_id,\n"
                    "        u.region,\n"
                    "        u.name,\n"
                    "        ROUND(SUM(o.amount) - COALESCE(SUM(r.refund_amount), 0), 2) AS net_spend\n"
                    "    FROM users u\n"
                    "    JOIN orders o ON u.user_id = o.user_id\n"
                    "    LEFT JOIN refunds r ON o.order_id = r.order_id\n"
                    "    GROUP BY u.user_id, u.region, u.name\n"
                    "),\n"
                    "ranked AS (\n"
                    "    SELECT\n"
                    "        region,\n"
                    "        name,\n"
                    "        net_spend,\n"
                    "        RANK() OVER (PARTITION BY region ORDER BY net_spend DESC) AS rnk\n"
                    "    FROM user_spend\n"
                    ")\n"
                    "SELECT region, name, net_spend, rnk\n"
                    "FROM ranked\n"
                    "WHERE rnk <= 2\n"
                    "ORDER BY region ASC, rnk ASC;\n"
                ),
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing 30-day cohort retention SQL query is pre-loaded in the editor with subtle "
                "repeat-matching and SQLite arithmetic flaws. Read the query, run Sample Tests to observe "
                "the incorrect repeat counts and rates, explain the bugs aloud, and repair it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一条初版 30 天复购留存率查询，但存在隐蔽的复购匹配与 SQLite 除法缺陷。"
                "请先阅读 SQL 并运行样例测试观察异常结果，口头诊断根因后再完成修复。"
            ),
            "debug_bugs_rubric": [
                "The EXISTS repeat subquery omits o.order_id != f.first_order_id, causing every user's first order to match itself with a 0-day gap.",
                "The EXISTS repeat subquery omits o.status = 'completed', allowing cancelled orders within 30 days to count as repeat purchases.",
                "Computes repeat_rate with SQLite integer division (SUM(is_repeat) / COUNT(*)) * 100 instead of 100.0 * SUM(is_repeat) / COUNT(*), truncating fractional rates to 0.",
            ],
            "debug_starter_code": {
                "sql": (
                    "WITH first_order AS (\n"
                    "    SELECT\n"
                    "        user_id,\n"
                    "        order_id AS first_order_id,\n"
                    "        order_date AS first_date,\n"
                    "        SUBSTR(order_date, 1, 7) AS cohort_month\n"
                    "    FROM (\n"
                    "        SELECT\n"
                    "            user_id,\n"
                    "            order_id,\n"
                    "            order_date,\n"
                    "            ROW_NUMBER() OVER (PARTITION BY user_id ORDER BY order_date ASC, order_id ASC) AS rn\n"
                    "        FROM orders\n"
                    "        WHERE status = 'completed'\n"
                    "    )\n"
                    "    WHERE rn = 1\n"
                    "),\n"
                    "repeat_flags AS (\n"
                    "    SELECT\n"
                    "        f.user_id,\n"
                    "        f.cohort_month,\n"
                    "        CASE WHEN EXISTS (\n"
                    "            SELECT 1 FROM orders o\n"
                    "            WHERE o.user_id = f.user_id\n"
                    "              AND (julianday(o.order_date) - julianday(f.first_date)) BETWEEN 0 AND 30\n"
                    "        ) THEN 1 ELSE 0 END AS is_repeat\n"
                    "    FROM first_order f\n"
                    ")\n"
                    "SELECT\n"
                    "    cohort_month,\n"
                    "    COUNT(*) AS cohort_size,\n"
                    "    SUM(is_repeat) AS repeat_users,\n"
                    "    ROUND((SUM(is_repeat) / COUNT(*)) * 100, 2) AS repeat_rate\n"
                    "FROM repeat_flags\n"
                    "GROUP BY cohort_month\n"
                    "ORDER BY cohort_month ASC;\n"
                ),
            },
        },
    },
    # =========================================================================
    # 2. data-etl-pipeline-mid (python — Parts 1, 2, 3)
    # =========================================================================
    "data-etl-pipeline-mid": {
        1: {
            "debug_task_note_en": (
                "An existing event-cleaning implementation is pre-loaded in the editor with subtle "
                "deduplication and validation bugs. Read the code, run Sample Tests to inspect the failure, "
                "diagnose the root causes aloud, and fix the pipeline."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版埋点清洗函数，其中包含隐蔽的去重与校验逻辑缺陷。"
                "请先通读代码并运行样例测试定位失败原因，口头说明根因后完成修复。"
            ),
            "debug_bugs_rubric": [
                "Overwrites by_id[eid] on duplicate event_id (last-write-wins) instead of preserving the earliest valid occurrence.",
                "Checks isinstance(ts, int) without excluding bool (isinstance(True, int) is True in Python), allowing boolean timestamps through.",
                "Sorts cleaned events only by ts instead of (ts, event_id), losing deterministic tie-breaking.",
            ],
            "debug_starter_code": {
                "python": (
                    "def clean_events(events: list[dict]) -> list[dict]:\n"
                    "    by_id: dict[str, dict] = {}\n"
                    "    for ev in events:\n"
                    "        eid = ev.get(\"event_id\")\n"
                    "        uid = ev.get(\"user_id\")\n"
                    "        etype = ev.get(\"event_type\")\n"
                    "        ts = ev.get(\"ts\")\n"
                    "        if not eid or not uid or not etype:\n"
                    "            continue\n"
                    "        if not isinstance(ts, int) or ts < 0:\n"
                    "            continue\n"
                    "        by_id[eid] = {\n"
                    "            \"event_id\": eid,\n"
                    "            \"user_id\": uid,\n"
                    "            \"event_type\": etype,\n"
                    "            \"ts\": ts,\n"
                    "        }\n"
                    "    cleaned = list(by_id.values())\n"
                    "    cleaned.sort(key=lambda x: x[\"ts\"])\n"
                    "    return cleaned\n"
                ),
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing user-sessionization implementation is pre-loaded in the editor with subtle "
                "boundary and ordering flaws. Read the code, run Sample Tests to see why sessions split "
                "incorrectly, articulate the root causes, and fix the implementation."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版用户会话切分代码，存在隐蔽的超时边界与排序缺陷。"
                "请先读码并运行样例测试定位错误切分原因，口头说明根因后完成修复。"
            ),
            "debug_bugs_rubric": [
                "Uses >= timeout_sec instead of strict > timeout_sec, incorrectly splitting a session when the gap equals timeout_sec.",
                "Compares ts against sessions[-1]['start'] instead of sessions[-1]['end'], measuring time since session start rather than inactivity since the previous event.",
                "Does not sort each user's timestamps before scanning, breaking when input events arrive out of chronological order.",
            ],
            "debug_starter_code": {
                "python": (
                    "def sessionize_events(events: list[dict], timeout_sec: int) -> dict[str, list[dict]]:\n"
                    "    by_user: dict[str, list[int]] = {}\n"
                    "    for ev in events:\n"
                    "        by_user.setdefault(ev[\"user_id\"], []).append(ev[\"ts\"])\n"
                    "    out: dict[str, list[dict]] = {}\n"
                    "    for uid, timestamps in by_user.items():\n"
                    "        sessions = []\n"
                    "        for ts in timestamps:\n"
                    "            if not sessions or ts - sessions[-1][\"start\"] >= timeout_sec:\n"
                    "                sessions.append({\"start\": ts, \"end\": ts, \"count\": 1})\n"
                    "            else:\n"
                    "                sessions[-1][\"end\"] = ts\n"
                    "                sessions[-1][\"count\"] += 1\n"
                    "        out[uid] = sessions\n"
                    "    return out\n"
                ),
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing conversion-funnel implementation is pre-loaded in the editor with subtle "
                "ordering flaws. Read the code, run Sample Tests to inspect the inflated funnel counts, "
                "explain the root causes aloud, and modify the logic to enforce strict chronological steps."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版转化漏斗计算代码，但在事件先后顺序约束上存在隐蔽缺陷。"
                "请先读码并运行样例测试观察计数偏差，口头分析根因后再完成改造与修复。"
            ),
            "debug_bugs_rubric": [
                "Collects matched funnel step indices into an unordered set per user without requiring step i to occur chronologically at or after step i - 1.",
                "Never sorts each user's events by timestamp ts before tracking sequential funnel progression.",
            ],
            "debug_starter_code": {
                "python": (
                    "def compute_funnel(events: list[dict], steps: list[str]) -> list[int]:\n"
                    "    if not steps:\n"
                    "        return []\n"
                    "    step_to_idx = {step: i for i, step in enumerate(steps)}\n"
                    "    by_user: dict[str, list[tuple[int, str]]] = {}\n"
                    "    for ev in events:\n"
                    "        by_user.setdefault(ev[\"user_id\"], []).append((ev[\"ts\"], ev[\"event_type\"]))\n"
                    "    counts = [0] * len(steps)\n"
                    "    for evs in by_user.values():\n"
                    "        reached = set()\n"
                    "        for _, etype in evs:\n"
                    "            if etype in step_to_idx:\n"
                    "                reached.add(step_to_idx[etype])\n"
                    "        for i in range(len(steps)):\n"
                    "            if i in reached:\n"
                    "                counts[i] += 1\n"
                    "            else:\n"
                    "                break\n"
                    "    return counts\n"
                ),
            },
        },
    },
    # =========================================================================
    # 3. qa-api-contract-mid (python, javascript, typescript — Parts 1, 2, 3)
    # =========================================================================
    "qa-api-contract-mid": {
        1: {
            "debug_task_note_en": (
                "An existing API contract validator is pre-loaded in the editor with subtle field-ordering "
                "and validation bugs. Read the implementation, run Sample Tests to inspect the missed and "
                "misordered violations, explain the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版接口契约校验器，但在字段排序与类型/边界校验上存在隐蔽缺陷。"
                "请先读码并运行样例测试定位漏报与乱序原因，口头说明根因后完成修复。"
            ),
            "debug_bugs_rubric": [
                "Iterates schema fields in raw insertion order instead of sorting schema keys alphabetically.",
                "Skips validation entirely when rule.required is false, bypassing type and range checks for optional fields that are present.",
                "Uses loose integer type checking (allowing bool in Python / non-integer floats in JS/TS) and truthy min/max checks that silently ignore a 0 bound.",
            ],
            "debug_starter_code": {
                "python": (
                    "def validate_contract(payload: dict, schema: dict) -> list[str]:\n"
                    "    errors = []\n"
                    "    for field, rule in schema.items():\n"
                    "        val = payload.get(field)\n"
                    "        if not rule.get(\"required\"):\n"
                    "            continue\n"
                    "        if val is None:\n"
                    "            errors.append(f\"{field}:missing\")\n"
                    "            continue\n"
                    "        t = rule.get(\"type\")\n"
                    "        ok = (\n"
                    "            (t == \"str\" and isinstance(val, str))\n"
                    "            or (t == \"bool\" and isinstance(val, bool))\n"
                    "            or (t == \"int\" and isinstance(val, int))\n"
                    "            or (t == \"list\" and isinstance(val, list))\n"
                    "        )\n"
                    "        if not ok:\n"
                    "            errors.append(f\"{field}:type\")\n"
                    "            continue\n"
                    "        if t == \"int\":\n"
                    "            if (rule.get(\"min\") and val < rule[\"min\"]) or (rule.get(\"max\") and val > rule[\"max\"]):\n"
                    "                errors.append(f\"{field}:range\")\n"
                    "    return errors\n"
                ),
                "javascript": (
                    "function validateContract(payload, schema) {\n"
                    "  const errors = [];\n"
                    "  for (const field of Object.keys(schema)) {\n"
                    "    const rule = schema[field];\n"
                    "    const val = payload[field];\n"
                    "    if (!rule.required) continue;\n"
                    "    if (val === undefined || val === null) {\n"
                    "      errors.push(`${field}:missing`);\n"
                    "      continue;\n"
                    "    }\n"
                    "    const t = rule.type;\n"
                    "    const ok =\n"
                    "      (t === \"str\" && typeof val === \"string\") ||\n"
                    "      (t === \"bool\" && typeof val === \"boolean\") ||\n"
                    "      (t === \"int\" && typeof val === \"number\") ||\n"
                    "      (t === \"list\" && Array.isArray(val));\n"
                    "    if (!ok) {\n"
                    "      errors.push(`${field}:type`);\n"
                    "      continue;\n"
                    "    }\n"
                    "    if (t === \"int\") {\n"
                    "      if ((rule.min && val < rule.min) || (rule.max && val > rule.max)) {\n"
                    "        errors.push(`${field}:range`);\n"
                    "      }\n"
                    "    }\n"
                    "  }\n"
                    "  return errors;\n"
                    "}\n"
                ),
                "typescript": (
                    "function validateContract(payload: Record<string, any>, schema: Record<string, any>): string[] {\n"
                    "  const errors: string[] = [];\n"
                    "  for (const field of Object.keys(schema)) {\n"
                    "    const rule = schema[field];\n"
                    "    const val = payload[field];\n"
                    "    if (!rule.required) continue;\n"
                    "    if (val === undefined || val === null) {\n"
                    "      errors.push(`${field}:missing`);\n"
                    "      continue;\n"
                    "    }\n"
                    "    const t = rule.type;\n"
                    "    const ok =\n"
                    "      (t === \"str\" && typeof val === \"string\") ||\n"
                    "      (t === \"bool\" && typeof val === \"boolean\") ||\n"
                    "      (t === \"int\" && typeof val === \"number\") ||\n"
                    "      (t === \"list\" && Array.isArray(val));\n"
                    "    if (!ok) {\n"
                    "      errors.push(`${field}:type`);\n"
                    "      continue;\n"
                    "    }\n"
                    "    if (t === \"int\") {\n"
                    "      if ((rule.min && val < rule.min) || (rule.max && val > rule.max)) {\n"
                    "        errors.push(`${field}:range`);\n"
                    "      }\n"
                    "    }\n"
                    "  }\n"
                    "  return errors;\n"
                    "}\n"
                ),
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing flaky-test detector is pre-loaded in the editor, but it misclassifies legitimate "
                "bugfixes and mishandles result ordering. Read the code, run Sample Tests to see the false "
                "positives, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版 Flaky 用例检测代码，但它会误报正常的修复提交并缺少去重排序。"
                "请先读码并运行样例测试定位误报原因，口头说明根因后完成修复。"
            ),
            "debug_bugs_rubric": [
                "Groups execution outcomes by test_id alone instead of (test_id, commit_sha), falsely flagging tests that failed on one commit and passed after a fix on another commit.",
                "Appends flaky test IDs into a plain list/array without deduplicating repeated triggers or sorting the final output alphabetically.",
            ],
            "debug_starter_code": {
                "python": (
                    "def detect_flaky_tests(runs: list[list]) -> list[str]:\n"
                    "    outcomes: dict[str, set[bool]] = {}\n"
                    "    flaky: list[str] = []\n"
                    "    for tid, _sha, passed in runs:\n"
                    "        seen = outcomes.setdefault(tid, set())\n"
                    "        seen.add(bool(passed))\n"
                    "        if len(seen) == 2:\n"
                    "            flaky.append(tid)\n"
                    "    return flaky\n"
                ),
                "javascript": (
                    "function detectFlakyTests(runs) {\n"
                    "  const outcomes = new Map();\n"
                    "  const flaky = [];\n"
                    "  for (const [tid, _sha, passed] of runs) {\n"
                    "    if (!outcomes.has(tid)) outcomes.set(tid, new Set());\n"
                    "    const seen = outcomes.get(tid);\n"
                    "    seen.add(Boolean(passed));\n"
                    "    if (seen.size === 2) flaky.push(tid);\n"
                    "  }\n"
                    "  return flaky;\n"
                    "}\n"
                ),
                "typescript": (
                    "function detectFlakyTests(runs: [string, string, boolean][]): string[] {\n"
                    "  const outcomes = new Map<string, Set<boolean>>();\n"
                    "  const flaky: string[] = [];\n"
                    "  for (const [tid, _sha, passed] of runs) {\n"
                    "    if (!outcomes.has(tid)) outcomes.set(tid, new Set());\n"
                    "    const seen = outcomes.get(tid)!;\n"
                    "    seen.add(Boolean(passed));\n"
                    "    if (seen.size === 2) flaky.push(tid);\n"
                    "  }\n"
                    "  return flaky;\n"
                    "}\n"
                ),
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing impacted-test selector is pre-loaded in the editor with subtle dependency-graph "
                "traversal flaws. Inspect the code, run Sample Tests to see which downstream tests are "
                "missed, explain the root causes aloud, and fix the traversal."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版受影响回归用例筛选代码，但在依赖图方向与传递遍历上存在隐蔽缺陷。"
                "请先读码并运行样例测试定位漏选原因，口头说明根因后再完成修复。"
            ),
            "debug_bugs_rubric": [
                "Builds the adjacency map in the forward direction (module -> dependency) instead of the reverse dependent direction (dependency -> consumer modules).",
                "Performs only a single 1-hop neighbor expansion instead of a full transitive BFS/DFS traversal over impacted modules.",
                "Returns matching test IDs without sorting them alphabetically.",
            ],
            "debug_starter_code": {
                "python": (
                    "def select_impacted_tests(\n"
                    "    changed_modules: list[str],\n"
                    "    module_deps: list[list[str]],\n"
                    "    test_targets: dict[str, list[str]],\n"
                    ") -> list[str]:\n"
                    "    graph: dict[str, list[str]] = {}\n"
                    "    for mod, dep in module_deps:\n"
                    "        graph.setdefault(mod, []).append(dep)\n"
                    "    impacted = set(changed_modules)\n"
                    "    for mod in list(impacted):\n"
                    "        for neighbor in graph.get(mod, []):\n"
                    "            impacted.add(neighbor)\n"
                    "    return [tid for tid, mods in test_targets.items() if any(m in impacted for m in mods)]\n"
                ),
                "javascript": (
                    "function selectImpactedTests(changedModules, moduleDeps, testTargets) {\n"
                    "  const graph = new Map();\n"
                    "  for (const [mod, dep] of moduleDeps) {\n"
                    "    if (!graph.has(mod)) graph.set(mod, []);\n"
                    "    graph.get(mod).push(dep);\n"
                    "  }\n"
                    "  const impacted = new Set(changedModules);\n"
                    "  for (const mod of [...impacted]) {\n"
                    "    for (const neighbor of graph.get(mod) || []) {\n"
                    "      impacted.add(neighbor);\n"
                    "    }\n"
                    "  }\n"
                    "  return Object.keys(testTargets).filter((tid) =>\n"
                    "    testTargets[tid].some((m) => impacted.has(m))\n"
                    "  );\n"
                    "}\n"
                ),
                "typescript": (
                    "function selectImpactedTests(\n"
                    "  changedModules: string[],\n"
                    "  moduleDeps: [string, string][],\n"
                    "  testTargets: Record<string, string[]>\n"
                    "): string[] {\n"
                    "  const graph = new Map<string, string[]>();\n"
                    "  for (const [mod, dep] of moduleDeps) {\n"
                    "    if (!graph.has(mod)) graph.set(mod, []);\n"
                    "    graph.get(mod)!.push(dep);\n"
                    "  }\n"
                    "  const impacted = new Set<string>(changedModules);\n"
                    "  for (const mod of [...impacted]) {\n"
                    "    for (const neighbor of graph.get(mod) || []) {\n"
                    "      impacted.add(neighbor);\n"
                    "    }\n"
                    "  }\n"
                    "  return Object.keys(testTargets).filter((tid) =>\n"
                    "    testTargets[tid].some((m) => impacted.has(m))\n"
                    "  );\n"
                    "}\n"
                ),
            },
        },
    },
    # =========================================================================
    # 4. qa-release-gate-junior (python, javascript, typescript — Parts 1, 2, 3)
    # =========================================================================
    "qa-release-gate-junior": {
        1: {
            "debug_task_note_en": (
                "An existing coupon-discount calculator is pre-loaded in the editor with subtle threshold "
                "and capping bugs. Read the function, run Sample Tests to observe the over-discount, "
                "explain the root causes aloud, and fix the edge cases."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版优惠券折扣计算函数，存在隐蔽的门槛边界与封顶逻辑缺陷。"
                "请先读码并运行样例测试定位超额折扣原因，口头说明根因后完成修复。"
            ),
            "debug_bugs_rubric": [
                "Uses subtotal_cents <= min_spend_cents instead of < min_spend_cents (and misses subtotal_cents <= 0 / max_discount_cents <= 0 guards), wrongly rejecting orders that exactly meet min_spend_cents.",
                "Checks raw > subtotal_cents instead of capping with min(raw, max_discount_cents, subtotal_cents), failing to apply max_discount_cents when raw exceeds the cap.",
            ],
            "debug_starter_code": {
                "python": (
                    "def calculate_discount_cents(\n"
                    "    subtotal_cents: int,\n"
                    "    min_spend_cents: int,\n"
                    "    percent_off: int,\n"
                    "    max_discount_cents: int,\n"
                    ") -> int:\n"
                    "    if subtotal_cents <= min_spend_cents or percent_off <= 0:\n"
                    "        return 0\n"
                    "    raw = (subtotal_cents * percent_off) // 100\n"
                    "    if max_discount_cents and raw > subtotal_cents:\n"
                    "        return max_discount_cents\n"
                    "    return raw\n"
                ),
                "javascript": (
                    "function calculateDiscountCents(subtotalCents, minSpendCents, percentOff, maxDiscountCents) {\n"
                    "  if (subtotalCents <= minSpendCents || percentOff <= 0) return 0;\n"
                    "  const raw = Math.floor((subtotalCents * percentOff) / 100);\n"
                    "  if (maxDiscountCents && raw > subtotalCents) {\n"
                    "    return maxDiscountCents;\n"
                    "  }\n"
                    "  return raw;\n"
                    "}\n"
                ),
                "typescript": (
                    "function calculateDiscountCents(\n"
                    "  subtotalCents: number,\n"
                    "  minSpendCents: number,\n"
                    "  percentOff: number,\n"
                    "  maxDiscountCents: number\n"
                    "): number {\n"
                    "  if (subtotalCents <= minSpendCents || percentOff <= 0) return 0;\n"
                    "  const raw = Math.floor((subtotalCents * percentOff) / 100);\n"
                    "  if (maxDiscountCents && raw > subtotalCents) {\n"
                    "    return maxDiscountCents;\n"
                    "  }\n"
                    "  return raw;\n"
                    "}\n"
                ),
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing crash-signature grouping function is pre-loaded in the editor with subtle "
                "regex normalization flaws. Read the code, run Sample Tests to see why identical crashes "
                "fail to cluster together, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版崩溃日志聚类代码，但在正则归一化处理上存在隐蔽缺陷。"
                "请先读码并运行样例测试观察同类崩溃为何未能合并，口头分析根因后完成修复。"
            ),
            "debug_bugs_rubric": [
                "Replaces individual digits (\\d) instead of contiguous digit sequences (\\d+), expanding multi-digit numbers into repeated <NUM> tokens that prevent grouping.",
                "Only trims outer whitespace without collapsing internal repeated whitespace (\\s+ -> single space).",
            ],
            "debug_starter_code": {
                "python": (
                    "import re\n\n"
                    "def group_crash_reports(messages: list[str]) -> dict[str, int]:\n"
                    "    counts: dict[str, int] = {}\n"
                    "    for msg in messages:\n"
                    "        sig = re.sub(r\"\\d\", \"<NUM>\", msg).strip()\n"
                    "        counts[sig] = counts.get(sig, 0) + 1\n"
                    "    return counts\n"
                ),
                "javascript": (
                    "function groupCrashReports(messages) {\n"
                    "  const counts = {};\n"
                    "  for (const msg of messages) {\n"
                    "    const sig = msg.replace(/\\d/g, \"<NUM>\").trim();\n"
                    "    counts[sig] = (counts[sig] || 0) + 1;\n"
                    "  }\n"
                    "  return counts;\n"
                    "}\n"
                ),
                "typescript": (
                    "function groupCrashReports(messages: string[]): Record<string, number> {\n"
                    "  const counts: Record<string, number> = {};\n"
                    "  for (const msg of messages) {\n"
                    "    const sig = msg.replace(/\\d/g, \"<NUM>\").trim();\n"
                    "    counts[sig] = (counts[sig] || 0) + 1;\n"
                    "  }\n"
                    "  return counts;\n"
                    "}\n"
                ),
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing release-gate evaluator is pre-loaded in the editor with subtle bug-status, "
                "threshold, and ordering flaws. Inspect the code, run Sample Tests to observe the mismatched "
                "decision output, explain the root causes aloud, and fix the gate logic."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版发版质量门禁代码，在缺陷状态过滤、阈值边界与阻断码排序上存在隐蔽缺陷。"
                "请先读码并运行样例测试定位输出偏差，口头说明根因后再完成修复。"
            ),
            "debug_bugs_rubric": [
                "Counts all P0 and P1 bugs regardless of status instead of filtering strictly to status == 'open' (fixed/wontfix bugs should not block release).",
                "Uses p1_count >= 2 instead of strictly > 2, falsely blocking releases that have 2 allowed open P1 bugs.",
                "Omits alphabetical sorting of the returned reasons list.",
            ],
            "debug_starter_code": {
                "python": (
                    "def evaluate_release_gate(bugs: list[dict], test_pass_rate: float, coverage_pct: float) -> dict:\n"
                    "    reasons = []\n"
                    "    p0_count = sum(1 for b in bugs if b.get(\"severity\") == \"P0\")\n"
                    "    p1_count = sum(1 for b in bugs if b.get(\"severity\") == \"P1\")\n"
                    "    if p0_count > 0:\n"
                    "        reasons.append(\"OPEN_P0\")\n"
                    "    if p1_count >= 2:\n"
                    "        reasons.append(\"TOO_MANY_P1\")\n"
                    "    if test_pass_rate < 98.0:\n"
                    "        reasons.append(\"LOW_PASS_RATE\")\n"
                    "    if coverage_pct < 80.0:\n"
                    "        reasons.append(\"LOW_COVERAGE\")\n"
                    "    return {\"approved\": len(reasons) == 0, \"reasons\": reasons}\n"
                ),
                "javascript": (
                    "function evaluateReleaseGate(bugs, testPassRate, coveragePct) {\n"
                    "  const reasons = [];\n"
                    "  const p0Count = bugs.filter((b) => b.severity === \"P0\").length;\n"
                    "  const p1Count = bugs.filter((b) => b.severity === \"P1\").length;\n"
                    "  if (p0Count > 0) reasons.push(\"OPEN_P0\");\n"
                    "  if (p1Count >= 2) reasons.push(\"TOO_MANY_P1\");\n"
                    "  if (testPassRate < 98.0) reasons.push(\"LOW_PASS_RATE\");\n"
                    "  if (coveragePct < 80.0) reasons.push(\"LOW_COVERAGE\");\n"
                    "  return { approved: reasons.length === 0, reasons };\n"
                    "}\n"
                ),
                "typescript": (
                    "function evaluateReleaseGate(\n"
                    "  bugs: any[],\n"
                    "  testPassRate: number,\n"
                    "  coveragePct: number\n"
                    "): { approved: boolean; reasons: string[] } {\n"
                    "  const reasons: string[] = [];\n"
                    "  const p0Count = bugs.filter((b) => b.severity === \"P0\").length;\n"
                    "  const p1Count = bugs.filter((b) => b.severity === \"P1\").length;\n"
                    "  if (p0Count > 0) reasons.push(\"OPEN_P0\");\n"
                    "  if (p1Count >= 2) reasons.push(\"TOO_MANY_P1\");\n"
                    "  if (testPassRate < 98.0) reasons.push(\"LOW_PASS_RATE\");\n"
                    "  if (coveragePct < 80.0) reasons.push(\"LOW_COVERAGE\");\n"
                    "  return { approved: reasons.length === 0, reasons };\n"
                    "}\n"
                ),
            },
        },
    },
    # =========================================================================
    # 5. ml-rag-retrieval-mid (python — Parts 1, 2, 3)
    # =========================================================================
    "ml-rag-retrieval-mid": {
        1: {
            "debug_task_note_en": (
                "An existing sliding-window text chunker is pre-loaded in the editor with subtle "
                "termination and tokenization flaws. Read the code, run Sample Tests to spot the "
                "redundant chunk output, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版滑动窗口文本切片函数，存在隐蔽的循环终止与分词缺陷。"
                "请先读码并运行样例测试定位多余切片问题，口头说明根因后完成修复。"
            ),
            "debug_bugs_rubric": [
                "Does not stop once end == len(words), emitting redundant trailing sub-chunks already covered by the previous window.",
                "Splits text with text.split(' ') instead of text.split(), producing empty tokens on consecutive spaces or whitespace-only strings.",
            ],
            "debug_starter_code": {
                "python": (
                    "def chunk_text(text: str, chunk_size: int, overlap: int) -> list[str]:\n"
                    "    if not text or chunk_size <= 0 or overlap < 0 or overlap >= chunk_size:\n"
                    "        return []\n"
                    "    words = text.split(\" \")\n"
                    "    step = chunk_size - overlap\n"
                    "    chunks = []\n"
                    "    start = 0\n"
                    "    n = len(words)\n"
                    "    while start < n:\n"
                    "        end = min(start + chunk_size, n)\n"
                    "        chunks.append(\" \".join(words[start:end]))\n"
                    "        start += step\n"
                    "    return chunks\n"
                ),
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing cosine Top-K search implementation is pre-loaded in the editor with subtle "
                "norm and tie-breaking bugs. Read the code, run Sample Tests to examine the skewed scores "
                "and ordering, articulate the root causes, and fix the retriever."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版余弦相似度 Top-K 检索代码，但在范数计算与平局排序上存在隐蔽缺陷。"
                "请先读码并运行样例测试检查分数与排序异常，口头说明根因后完成修复。"
            ),
            "debug_bugs_rubric": [
                "Uses squared L2 norms sum(x * x ...) without math.sqrt(...), distorting cosine similarity whenever vector magnitudes differ from 1.",
                "Sorts (sim, doc_id) tuples with reverse=True, which breaks equal-score ties by doc_id descending instead of ascending.",
            ],
            "debug_starter_code": {
                "python": (
                    "import math\n\n"
                    "def search_top_k(query_vec: list[float], docs: list[dict], k: int) -> list[dict]:\n"
                    "    if k <= 0 or not docs:\n"
                    "        return []\n"
                    "    q_norm = sum(x * x for x in query_vec)\n"
                    "    scored = []\n"
                    "    for doc in docs:\n"
                    "        v = doc[\"vec\"]\n"
                    "        v_norm = sum(x * x for x in v)\n"
                    "        if q_norm == 0.0 or v_norm == 0.0:\n"
                    "            sim = 0.0\n"
                    "        else:\n"
                    "            dot = sum(a * b for a, b in zip(query_vec, v))\n"
                    "            sim = dot / (q_norm * v_norm)\n"
                    "        scored.append((sim, doc[\"id\"]))\n"
                    "    scored.sort(reverse=True)\n"
                    "    return [{\"id\": doc_id, \"score\": round(sim, 4)} for sim, doc_id in scored[:k]]\n"
                ),
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing retrieval evaluator for Recall@K and MRR is pre-loaded in the editor with "
                "subtle cutoff and aggregation flaws. Read the code, run Sample Tests to see the "
                "understated metrics, explain the root causes aloud, and fix the evaluator."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版检索评测（Recall@K 与 MRR）代码，但在截断边界与指标累加逻辑上存在隐蔽缺陷。"
                "请先读码并运行样例测试定位指标偏差，口头说明根因后再完成修复。"
            ),
            "debug_bugs_rubric": [
                "Uses an off-by-one slice [:max(k - 1, 0)] instead of [:k], dropping the k-th retrieved document.",
                "Computes hits over raw lists without deduplicating top_k and relevant into sets, skewing Recall@K on duplicate IDs.",
                "Accumulates rr += 1.0 / idx without breaking on the first relevant hit, inflating MRR when multiple relevant documents appear in top_k.",
            ],
            "debug_starter_code": {
                "python": (
                    "def evaluate_retrieval(eval_cases: list[dict], k: int) -> dict[str, float]:\n"
                    "    recalls = []\n"
                    "    rrs = []\n"
                    "    for case in eval_cases:\n"
                    "        rel = case.get(\"relevant\") or []\n"
                    "        if not rel:\n"
                    "            continue\n"
                    "        top_k = (case.get(\"retrieved\") or [])[: max(k - 1, 0)]\n"
                    "        hits = sum(1 for doc_id in top_k if doc_id in rel)\n"
                    "        recalls.append(hits / len(rel))\n"
                    "        rr = 0.0\n"
                    "        for idx, doc_id in enumerate(top_k, 1):\n"
                    "            if doc_id in rel:\n"
                    "                rr += 1.0 / idx\n"
                    "        rrs.append(rr)\n"
                    "    if not recalls:\n"
                    "        return {\"recall_at_k\": 0.0, \"mrr\": 0.0}\n"
                    "    return {\n"
                    "        \"recall_at_k\": round(sum(recalls) / len(recalls), 4),\n"
                    "        \"mrr\": round(sum(rrs) / len(rrs), 4),\n"
                    "    }\n"
                ),
            },
        },
    },
    # =========================================================================
    # 6. ml-model-metrics-senior (python — Parts 1, 2, 3)
    # =========================================================================
    "ml-model-metrics-senior": {
        1: {
            "debug_task_note_en": (
                "An existing binary classification metrics helper is pre-loaded in the editor with subtle "
                "confusion-matrix, formula, and rounding bugs. Inspect the code, run Sample Tests to spot "
                "the wrong F1 and precision values, explain every bug aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版二分类指标统计函数，在混淆矩阵分支、F1 公式与小数精度上存在隐蔽缺陷。"
                "请先通读代码并运行样例测试排查指标异常，口头指出所有根因后再完成修复。"
            ),
            "debug_bugs_rubric": [
                "Swaps the fp and fn branches (counting yt == 1, yp == 0 as fp and yt == 0, yp == 1 as fn), which breaks on asymmetric error distributions.",
                "Omits the factor of 2 in the F1 harmonic-mean formula (computes precision * recall / (precision + recall) instead of 2 * precision * recall / (precision + recall)).",
                "Rounds precision, recall, and f1 to 2 decimal places instead of the required 4 decimal places.",
            ],
            "debug_starter_code": {
                "python": (
                    "def compute_metrics(y_true: list[int], y_pred: list[int]) -> dict:\n"
                    "    tp = fp = fn = tn = 0\n"
                    "    for yt, yp in zip(y_true, y_pred):\n"
                    "        if yt == 1 and yp == 1:\n"
                    "            tp += 1\n"
                    "        elif yt == 1 and yp == 0:\n"
                    "            fp += 1\n"
                    "        elif yt == 0 and yp == 1:\n"
                    "            fn += 1\n"
                    "        else:\n"
                    "            tn += 1\n"
                    "    precision = tp / (tp + fp) if (tp + fp) else 0.0\n"
                    "    recall = tp / (tp + fn) if (tp + fn) else 0.0\n"
                    "    f1 = (precision * recall / (precision + recall)) if (precision + recall) else 0.0\n"
                    "    return {\n"
                    "        \"tp\": tp,\n"
                    "        \"fp\": fp,\n"
                    "        \"fn\": fn,\n"
                    "        \"tn\": tn,\n"
                    "        \"precision\": round(precision, 2),\n"
                    "        \"recall\": round(recall, 2),\n"
                    "        \"f1\": round(f1, 2),\n"
                    "    }\n"
                ),
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing threshold-tuning implementation is pre-loaded in the editor with subtle "
                "constraint-boundary and tie-handling bugs. Read the code, run Sample Tests to see why "
                "a suboptimal threshold is chosen, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版最优分类阈值寻优代码，在约束边界、同概率样本分组与平局选择上存在隐蔽缺陷。"
                "请先读码并运行样例测试分析为何未选中最优阈值，口头说明根因后完成修复。"
            ),
            "debug_bugs_rubric": [
                "Checks strict precision > min_precision instead of precision >= min_precision, discarding valid thresholds that sit right on the constraint boundary.",
                "Updates and evaluates metrics per individual sample instead of batching all samples with equal probability t together before computing precision and recall.",
                "Uses f1 >= best_f1 while scanning thresholds descending, preferring lower thresholds on F1 ties instead of the required higher threshold.",
            ],
            "debug_starter_code": {
                "python": (
                    "def find_best_threshold(y_true: list[int], probs: list[float], min_precision: float) -> dict:\n"
                    "    total_pos = sum(y_true)\n"
                    "    if not probs or total_pos == 0:\n"
                    "        return {\"threshold\": None, \"f1\": 0.0}\n"
                    "    pairs = sorted(zip(probs, y_true), key=lambda x: -x[0])\n"
                    "    tp = fp = 0\n"
                    "    best_t = None\n"
                    "    best_f1 = -1.0\n"
                    "    for t, yt in pairs:\n"
                    "        if yt == 1:\n"
                    "            tp += 1\n"
                    "        else:\n"
                    "            fp += 1\n"
                    "        precision = tp / (tp + fp)\n"
                    "        if precision > min_precision:\n"
                    "            recall = tp / total_pos\n"
                    "            f1 = (2 * precision * recall / (precision + recall)) if (precision + recall) else 0.0\n"
                    "            if f1 >= best_f1:\n"
                    "                best_f1 = f1\n"
                    "                best_t = t\n"
                    "    if best_t is None:\n"
                    "        return {\"threshold\": None, \"f1\": 0.0}\n"
                    "    return {\"threshold\": best_t, \"f1\": round(best_f1, 4)}\n"
                ),
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing PSI drift-monitoring function is pre-loaded in the editor with subtle "
                "logarithm, clamping, and threshold-boundary flaws. Read the code, run Sample Tests to "
                "inspect the underestimated PSI score, explain the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份初版 PSI 特征漂移监控函数，在对数底数、零占比平滑与告警分级边界上存在隐蔽缺陷。"
                "请先读码并运行样例测试排查 PSI 数值偏低的原因，口头说明根因后再完成修复。"
            ),
            "debug_bugs_rubric": [
                "Uses math.log10(a / e) instead of the natural logarithm math.log(a / e), understating PSI by a factor of ln(10).",
                "Clamps only expected_dist (e) to 1e-6 while leaving actual_dist (a) unclamped, causing a math domain error when any production bucket has 0.0 proportion.",
                "Uses inclusive <= 0.1 and <= 0.25 status thresholds instead of strict < 0.1 and < 0.25.",
            ],
            "debug_starter_code": {
                "python": (
                    "import math\n\n"
                    "def compute_psi(expected_dist: list[float], actual_dist: list[float]) -> dict:\n"
                    "    psi = 0.0\n"
                    "    for e_raw, a_raw in zip(expected_dist, actual_dist):\n"
                    "        e = max(float(e_raw), 1e-6)\n"
                    "        a = float(a_raw)\n"
                    "        psi += (a - e) * math.log10(a / e)\n"
                    "    status = \"stable\" if psi <= 0.1 else (\"warning\" if psi <= 0.25 else \"drift\")\n"
                    "    return {\"psi\": round(psi, 4), \"status\": status}\n"
                ),
            },
        },
    },
}
