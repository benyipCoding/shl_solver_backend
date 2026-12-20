"""Extra Karat bilingual (EN + ZH) seed question sets for Backend Engineering.

Contains 7 high-fidelity progressive mock interview sets (4 mid + 3 senior):
1. backend-order-ledger-mid (mid): Payment Ledger Reconciliation & Idempotent Settlement Engine
2. backend-cache-ttl-mid (mid): Multi-Tenant LRU Cache with TTL & Prefix Invalidation
3. backend-job-queue-mid (mid): Delayed Job Queue, Retry Backoff & Dead-Letter Scheduler
4. backend-feature-flag-mid (mid): Feature Flag Rule Engine & Progressive Traffic Rollout
5. backend-inventory-lock-senior (senior): Flash-Sale Inventory Reservation & Expiry Coordinator
6. backend-distributed-trace-senior (senior): Distributed Trace Span Assembler & Critical Path Profiler
7. backend-log-compaction-senior (senior): Write-Ahead Log Compaction & Point-in-Time KV Recovery
"""
from __future__ import annotations

BACKEND_EXTRA_SEED_SETS: list[dict] = [
    # =========================================================================
    # BACKEND EXTRA 1 (Mid): Payment Ledger Reconciliation & Idempotent Settlement Engine
    # =========================================================================
    {
        "slug": "backend-order-ledger-mid",
        "title": "Payment Ledger Reconciliation & Idempotent Settlement Engine",
        "domain": "backend",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Payment Ledger Reconciliation & Idempotent Settlement Engine",
            "title_zh": "支付账本对账与幂等清结算引擎",
            "domain": "backend",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Build an idempotent payment ledger aggregator, a two-way bank statement reconciliation engine, and a multi-currency fee-adjusted settlement processor with anomaly holding.",
            "summary_zh": "实现支付账本幂等去重汇总、内部打款单与银行回单双向对账引擎，以及支持多币种费率清结算与异常交易拦截的批处理系统。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Idempotency Keys & Double-Entry Ledger Integrity",
                    "topic_zh": "幂等键设计与复式记账账本一致性",
                    "prompt_en": "Your payment service processes millions of charges and refunds daily. Why is a double-entry immutable ledger preferred over updating a single `merchant_balance` column in place, and how do you guarantee that retried webhook or API calls with the same idempotency key never double-post ledger entries?",
                    "prompt_zh": "你的支付系统每天处理数百万笔扣款与退款。为什么金融系统偏好不可变的复式记账账本，而不是直接原地 `UPDATE merchant_balance`？此外，如何保证带有相同幂等键的重试请求或 Webhook 绝不会重复入账？",
                    "key_points": [
                        "Double-entry append-only ledger ensures every debit has an equal credit, providing full auditability and reproducible point-in-time balances",
                        "Enforce a database unique constraint on `(merchant_id, idempotency_key)` inside the same ACID transaction as the ledger insert",
                        "Store request payload fingerprint/hash alongside the idempotency record to reject key reuse with mismatched parameters (HTTP 422/409)",
                        "Separate write-ahead ledger posting from asynchronously materialized balance snapshots or cache updates",
                    ],
                    "follow_ups": [
                        "What happens if the client retries while the first request is still calling an external card network?",
                        "How long should idempotency keys be retained, and how do you partition the idempotency table?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "T+1 Settlement Reconciliation & Discrepancy Handling",
                    "topic_zh": "T+1 清结算对账架构与差错治理",
                    "prompt_en": "Every morning at 03:00 UTC your bank partner drops a settlement CSV covering yesterday's payouts. Walk through how you design an automated T+1 reconciliation pipeline, how you distinguish transient cutoff timing differences from real money leaks, and how you safely remediate duplicate bank payouts.",
                    "prompt_zh": "每天凌晨银行渠道会推送前一日的清结算对账文件。请阐述自动化 T+1 对账流水线的设计思路：如何区分跨日切时间差与真实资金差异？如果发现银行重复打款或金额错账，该如何安全处置？",
                    "key_points": [
                        "Normalize bank feeds into a canonical staging schema with ingestion checksums and idempotent batch IDs",
                        "Use a suspense/aging window (e.g., 24-48h pending bucket) to absorb UTC midnight cutoff timing differences before escalating",
                        "Classify discrepancies by severity (missing payout, duplicate payout, FX/fee mismatch, unmatched bank credit) and route to automated retries vs finance alerts",
                        "Never delete or mutate settled ledger rows; post explicit compensating/adjustment journal entries linked to the original payout ID",
                    ],
                    "follow_ups": [
                        "Why should all monetary amounts and FX rates be stored as integer minor units / basis points rather than IEEE 754 floats?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Idempotent Ledger Deduplication & Merchant Net Balance",
                    "title_zh": "Part 1：支付事件幂等去重与商户净余额计算",
                    "prompt_markdown_en": """### Background
Your payment gateway receives a stream of webhook and API ledger events that may contain duplicate retries due to network timeouts.

### Problem Statement
Write `aggregate_merchant_balances(events)` (JS/TS: `aggregateMerchantBalances(events)`) that processes a list of event dicts in order and returns a dict `{merchant_id: net_balance_cents}`.

Each event has the shape:
```json
{
  "idempotency_key": "ik_101",
  "merchant_id": "m_acme",
  "type": "CHARGE",
  "amount_cents": 5000,
  "status": "SUCCEEDED"
}
```
Rules:
1. **First-write-wins idempotency**: Maintain seen `idempotency_key`s across all events. If an event's `idempotency_key` has already been seen earlier in `events`, **ignore** it completely (even if its `status` or `amount_cents` differs).
2. **Status filtering**: Among non-duplicate events, only events with `status == "SUCCEEDED"` affect merchant balances. Events with `"FAILED"` or `"PENDING"` do not alter balances (though their `idempotency_key` is still recorded as seen).
3. **Balance updates** for deduplicated `"SUCCEEDED"` events:
   - `"CHARGE"` adds `+amount_cents`
   - `"REFUND"` subtracts `-amount_cents`
   - `"VOID"` adds `0` (authorization cancelled prior to capture)
4. **Output inclusion**: Include every `merchant_id` that had **at least one** deduplicated `"SUCCEEDED"` event (even if its net balance ends at `0` or is negative). Omit merchants that only had `"FAILED"`/`"PENDING"` events.

### Constraints & Notes
- `amount_cents` is a non-negative integer.
- If `events` is empty, return `{}`.

### Example
```text
events = [
  {"idempotency_key": "k1", "merchant_id": "m1", "type": "CHARGE", "amount_cents": 1000, "status": "SUCCEEDED"},
  {"idempotency_key": "k1", "merchant_id": "m1", "type": "CHARGE", "amount_cents": 1000, "status": "SUCCEEDED"},
  {"idempotency_key": "k2", "merchant_id": "m1", "type": "REFUND", "amount_cents": 400,  "status": "SUCCEEDED"},
  {"idempotency_key": "k3", "merchant_id": "m2", "type": "CHARGE", "amount_cents": 900,  "status": "FAILED"},
  {"idempotency_key": "k3", "merchant_id": "m2", "type": "CHARGE", "amount_cents": 900,  "status": "SUCCEEDED"}
]
Output: {"m1": 600}
```
Notice `"k3"` was first seen as `"FAILED"`, so the duplicate `"k3"` with `"SUCCEEDED"` is ignored and `"m2"` is excluded.""",
                    "prompt_markdown_zh": """### 背景
支付网关接收来自上游 API 与 Webhook 的账本事件流，网络超时会导致同一个幂等键被重复投递。

### 题目要求
实现 `aggregate_merchant_balances(events)`（JS/TS 为 `aggregateMerchantBalances(events)`），按顺序处理事件列表并返回 `{merchant_id: net_balance_cents}`。

每条事件包含字段：`idempotency_key`、`merchant_id`、`type`（`"CHARGE"` / `"REFUND"` / `"VOID"`）、`amount_cents`（非负整数）、`status`（`"SUCCEEDED"` / `"FAILED"` / `"PENDING"`）。

处理规则：
1. **首次到达优先幂等（First-write-wins）**：记录所有已出现过的 `idempotency_key`。若后续事件携带已见过的 `idempotency_key`，**直接丢弃**（即便其 `status` 或金额不同）。
2. **状态过滤**：在去重后的事件中，仅 `status == "SUCCEEDED"` 的事件计入商户余额；`"FAILED"` 与 `"PENDING"` 不改变余额，但依然占用其 `idempotency_key`。
3. **余额变更规则**（针对去重且 `SUCCEEDED` 的事件）：
   - `"CHARGE"`：`+amount_cents`
   - `"REFUND"`：`-amount_cents`
   - `"VOID"`：`+0`（未请款撤销）
4. **输出范围**：仅包含**至少有一条去重后 `SUCCEEDED` 事件**的商户（即使其最终净余额为 `0` 或负数）；仅有失败/处理中事件的商户不出现在结果字典中。

### 示例
若 `k3` 首次到达为 `FAILED`，后续重复的 `k3 (SUCCEEDED)` 必须被忽略，商户 `m2` 不会出现在返回结果中。""",
                    "glossary_en": {
                        "idempotency key": "A unique client-supplied token guaranteeing that retrying the same operation does not apply it multiple times.",
                        "void": "Cancellation of an authorized payment before funds are captured or settled.",
                        "minor units": "Smallest indivisible currency unit (e.g. cents for USD) used to avoid floating-point rounding errors.",
                    },
                    "glossary_zh": {
                        "幂等键 (Idempotency Key)": "由调用方生成的唯一请求标识，确保网络重试不会导致重复扣款或入账。",
                        "撤销 (Void)": "在资金实际请款清算前取消预授权交易，净资金变动为 0。",
                        "最小货币单位 (Minor Units)": "如美分、人民币分，使用整数运算可彻底规避浮点数精度误差。",
                    },
                    "reading_traps": [
                        "Record idempotency_key in the seen set even when the first occurrence is FAILED or PENDING",
                        "Include merchants whose net balance ends at 0 (e.g., CHARGE + equal REFUND, or VOID) as long as they had a SUCCEEDED event",
                        "Merchant net balance can be negative if refunds exceed charges",
                    ],
                    "entry_function": {
                        "python": "aggregate_merchant_balances",
                        "javascript": "aggregateMerchantBalances",
                        "typescript": "aggregateMerchantBalances",
                    },
                    "starter_code": {
                        "python": """def aggregate_merchant_balances(events: list[dict]) -> dict[str, int]:
    # Write your solution here
    pass
""",
                        "javascript": """function aggregateMerchantBalances(events) {
  // Write your solution here
}
""",
                        "typescript": """function aggregateMerchantBalances(events: Array<Record<string, any>>): Record<string, number> {
  // Write your solution here
  return {};
}
""",
                    },
                    "reference_solution": {
                        "python": """def aggregate_merchant_balances(events: list[dict]) -> dict[str, int]:
    seen_keys: set[str] = set()
    balances: dict[str, int] = {}
    for ev in events:
        key = ev["idempotency_key"]
        if key in seen_keys:
            continue
        seen_keys.add(key)
        if ev.get("status") != "SUCCEEDED":
            continue
        mid = ev["merchant_id"]
        amt = int(ev["amount_cents"])
        ev_type = ev["type"]
        if mid not in balances:
            balances[mid] = 0
        if ev_type == "CHARGE":
            balances[mid] += amt
        elif ev_type == "REFUND":
            balances[mid] -= amt
        elif ev_type == "VOID":
            balances[mid] += 0
    return balances
""",
                        "javascript": """function aggregateMerchantBalances(events) {
  const seenKeys = new Set();
  const balances = {};
  for (const ev of events) {
    const key = ev.idempotency_key;
    if (seenKeys.has(key)) continue;
    seenKeys.add(key);
    if (ev.status !== "SUCCEEDED") continue;
    const mid = ev.merchant_id;
    const amt = ev.amount_cents;
    if (!Object.prototype.hasOwnProperty.call(balances, mid)) {
      balances[mid] = 0;
    }
    if (ev.type === "CHARGE") {
      balances[mid] += amt;
    } else if (ev.type === "REFUND") {
      balances[mid] -= amt;
    }
  }
  return balances;
}
""",
                        "typescript": """function aggregateMerchantBalances(events: Array<Record<string, any>>): Record<string, number> {
  const seenKeys = new Set<string>();
  const balances: Record<string, number> = {};
  for (const ev of events) {
    const key: string = ev.idempotency_key;
    if (seenKeys.has(key)) continue;
    seenKeys.add(key);
    if (ev.status !== "SUCCEEDED") continue;
    const mid: string = ev.merchant_id;
    const amt: number = ev.amount_cents;
    if (!Object.prototype.hasOwnProperty.call(balances, mid)) {
      balances[mid] = 0;
    }
    if (ev.type === "CHARGE") {
      balances[mid] += amt;
    } else if (ev.type === "REFUND") {
      balances[mid] -= amt;
    }
  }
  return balances;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "dedup_first_wins_and_failed_key_blocks_retry",
                            "args": [[
                                {"idempotency_key": "k1", "merchant_id": "m1", "type": "CHARGE", "amount_cents": 1000, "status": "SUCCEEDED"},
                                {"idempotency_key": "k1", "merchant_id": "m1", "type": "CHARGE", "amount_cents": 1000, "status": "SUCCEEDED"},
                                {"idempotency_key": "k2", "merchant_id": "m1", "type": "REFUND", "amount_cents": 400, "status": "SUCCEEDED"},
                                {"idempotency_key": "k3", "merchant_id": "m2", "type": "CHARGE", "amount_cents": 900, "status": "FAILED"},
                                {"idempotency_key": "k3", "merchant_id": "m2", "type": "CHARGE", "amount_cents": 900, "status": "SUCCEEDED"},
                            ]],
                            "expected": {"m1": 600},
                        },
                        {
                            "name": "void_and_negative_net_balance",
                            "args": [[
                                {"idempotency_key": "a1", "merchant_id": "m_void", "type": "VOID", "amount_cents": 500, "status": "SUCCEEDED"},
                                {"idempotency_key": "a2", "merchant_id": "m_neg", "type": "CHARGE", "amount_cents": 200, "status": "SUCCEEDED"},
                                {"idempotency_key": "a3", "merchant_id": "m_neg", "type": "REFUND", "amount_cents": 550, "status": "SUCCEEDED"},
                            ]],
                            "expected": {"m_void": 0, "m_neg": -350},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_events",
                            "args": [[]],
                            "expected": {},
                        },
                        {
                            "name": "duplicate_key_different_merchant_ignored_and_zero_balance_kept",
                            "args": [[
                                {"idempotency_key": "x1", "merchant_id": "m1", "type": "CHARGE", "amount_cents": 300, "status": "SUCCEEDED"},
                                {"idempotency_key": "x1", "merchant_id": "m2", "type": "CHARGE", "amount_cents": 999, "status": "SUCCEEDED"},
                                {"idempotency_key": "x2", "merchant_id": "m1", "type": "REFUND", "amount_cents": 300, "status": "SUCCEEDED"},
                                {"idempotency_key": "x3", "merchant_id": "m3", "type": "CHARGE", "amount_cents": 500, "status": "PENDING"},
                            ]],
                            "expected": {"m1": 0},
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Use a hash set `seen_keys` checked at the top of the loop before checking `status`.",
                        "Initialize `balances[merchant_id] = 0` as soon as a deduplicated SUCCEEDED event is seen, even for VOID.",
                        "Apply `+amount_cents` for CHARGE, `-amount_cents` for REFUND, and `0` for VOID.",
                    ],
                    "hint_ladder_zh": [
                        "在循环最开始就用 `seen_keys` 集合判断并记录幂等键，早于对 `status` 的判断。",
                        "一旦遇到去重后的 `SUCCEEDED` 事件（含 `VOID`），先初始化 `balances[merchant_id] = 0` 以确保 0 余额商户被保留。",
                        "分别对 `CHARGE` 加金额、`REFUND` 减金额、`VOID` 加 0。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Two-Way Ledger & Bank Statement Reconciliation",
                    "title_zh": "Part 2：内部打款账本与银行回单双向对账",
                    "prompt_markdown_en": """### Background
After dispatching merchant payouts, you receive a daily bank statement feed and must detect every settlement discrepancy automatically.

### Problem Statement
Write `reconcile_ledger(internal_payouts, bank_statements)` (JS/TS: `reconcileLedger(internalPayouts, bankStatements)`):
- `internal_payouts`: list of dicts `{"payout_id": str, "amount_cents": int}` (each `payout_id` in `internal_payouts` is unique).
- `bank_statements`: list of dicts `{"bank_tx_id": str, "payout_id": str, "amount_cents": int}`. A bank bug may cause multiple rows to share the same `payout_id`.

Classify every `payout_id` appearing in either list according to these **mutually exclusive** rules (checked in priority order):
1. `"duplicate_in_bank"`: `payout_id` appears **2 or more times** in `bank_statements` (regardless of whether it exists in `internal_payouts` or whether amounts match).
2. `"missing_in_bank"`: `payout_id` is in `internal_payouts`, and appears **0 times** in `bank_statements`.
3. `"unmatched_in_bank"`: `payout_id` appears **1 time** in `bank_statements`, and does **not** exist in `internal_payouts`.
4. `"amount_mismatch"`: `payout_id` appears **1 time** in both lists, and `internal.amount_cents != bank.amount_cents`.
5. Otherwise (appears once in both with identical `amount_cents`), it is reconciled cleanly and omitted from all discrepancy lists.

Return a dict with exact keys:
```json
{
  "missing_in_bank": [...],
  "unmatched_in_bank": [...],
  "amount_mismatch": [...],
  "duplicate_in_bank": [...]
}
```
Every list must contain **unique `payout_id` strings sorted lexicographically**.

### Example
```text
internal = [{"payout_id": "p1", "amount_cents": 500}, {"payout_id": "p2", "amount_cents": 700}, {"payout_id": "p3", "amount_cents": 300}]
bank = [
  {"bank_tx_id": "b1", "payout_id": "p1", "amount_cents": 500},
  {"bank_tx_id": "b2", "payout_id": "p2", "amount_cents": 650},
  {"bank_tx_id": "b3", "payout_id": "p4", "amount_cents": 100},
  {"bank_tx_id": "b4", "payout_id": "p4", "amount_cents": 100}
]
Output: {
  "missing_in_bank": ["p3"],
  "unmatched_in_bank": [],
  "amount_mismatch": ["p2"],
  "duplicate_in_bank": ["p4"]
}
```""",
                    "prompt_markdown_zh": """### 背景
每日向商户打款后，系统会收到银行返回的结算流水，需要自动比对内部打款单与银行回单，定位全部对账差异。

### 题目要求
实现 `reconcile_ledger(internal_payouts, bank_statements)`（JS/TS 为 `reconcileLedger(internalPayouts, bankStatements)`）：
- `internal_payouts`：`{"payout_id": str, "amount_cents": int}` 列表（内部 `payout_id` 唯一）。
- `bank_statements`：`{"bank_tx_id": str, "payout_id": str, "amount_cents": int}` 列表（银行流水可能因重复打款出现多个相同的 `payout_id`）。

对出现在任意一侧的所有 `payout_id`，按以下**互斥优先级**分类：
1. `"duplicate_in_bank"`：在 `bank_statements` 中出现 **2 次及以上**（无论内部是否存在、金额是否一致，均优先归为此类）。
2. `"missing_in_bank"`：存在于 `internal_payouts`，但在 `bank_statements` 中出现 **0 次**。
3. `"unmatched_in_bank"`：在 `bank_statements` 中仅出现 **1 次**，但不存在于 `internal_payouts`。
4. `"amount_mismatch"`：两侧均恰好出现 **1 次**，但 `amount_cents` 不相等。
5. 两侧均恰好出现 1 次且金额一致的为平账记录，不输出。

返回固定包含上述 4 个键的字典，每个列表为**按字典序升序排列的唯一 `payout_id` 列表**。""",
                    "glossary_en": {
                        "two-way reconciliation": "Comparing two independent transaction records (internal ledger vs external bank statement) to verify completeness and accuracy.",
                        "unmatched credit": "A settlement line appearing on a bank statement without a corresponding internal ledger record.",
                    },
                    "glossary_zh": {
                        "双向对账": "将内部业务账本与外部银行回单两套独立账目逐笔比对，核验完整性与金额一致性。",
                        "单边账 (Unmatched Entry)": "仅出现在银行回单中、但内部账本无对应记录的异常流水。",
                    },
                    "reading_traps": [
                        "Duplicate bank entries take precedence over unmatched_in_bank and amount_mismatch",
                        "Always return all four keys even when their lists are empty",
                        "Sort each list in lexicographical (ASCII) order",
                    ],
                    "entry_function": {
                        "python": "reconcile_ledger",
                        "javascript": "reconcileLedger",
                        "typescript": "reconcileLedger",
                    },
                    "starter_code": {
                        "python": """def reconcile_ledger(internal_payouts: list[dict], bank_statements: list[dict]) -> dict[str, list[str]]:
    # Write your solution here
    pass
""",
                        "javascript": """function reconcileLedger(internalPayouts, bankStatements) {
  // Write your solution here
}
""",
                        "typescript": """function reconcileLedger(
  internalPayouts: Array<Record<string, any>>,
  bankStatements: Array<Record<string, any>>
): Record<string, string[]> {
  // Write your solution here
  return {
    missing_in_bank: [],
    unmatched_in_bank: [],
    amount_mismatch: [],
    duplicate_in_bank: [],
  };
}
""",
                    },
                    "reference_solution": {
                        "python": """def reconcile_ledger(internal_payouts: list[dict], bank_statements: list[dict]) -> dict[str, list[str]]:
    internal_map: dict[str, int] = {p["payout_id"]: int(p["amount_cents"]) for p in internal_payouts}
    bank_groups: dict[str, list[int]] = {}
    for row in bank_statements:
        pid = row["payout_id"]
        bank_groups.setdefault(pid, []).append(int(row["amount_cents"]))

    missing_in_bank: list[str] = []
    unmatched_in_bank: list[str] = []
    amount_mismatch: list[str] = []
    duplicate_in_bank: list[str] = []

    all_ids = sorted(set(internal_map.keys()) | set(bank_groups.keys()))
    for pid in all_ids:
        b_list = bank_groups.get(pid, [])
        if len(b_list) >= 2:
            duplicate_in_bank.append(pid)
        elif len(b_list) == 0:
            missing_in_bank.append(pid)
        elif pid not in internal_map:
            unmatched_in_bank.append(pid)
        elif internal_map[pid] != b_list[0]:
            amount_mismatch.append(pid)

    return {
        "missing_in_bank": missing_in_bank,
        "unmatched_in_bank": unmatched_in_bank,
        "amount_mismatch": amount_mismatch,
        "duplicate_in_bank": duplicate_in_bank,
    }
""",
                        "javascript": """function reconcileLedger(internalPayouts, bankStatements) {
  const internalMap = new Map();
  for (const p of internalPayouts) {
    internalMap.set(p.payout_id, p.amount_cents);
  }
  const bankGroups = new Map();
  for (const row of bankStatements) {
    if (!bankGroups.has(row.payout_id)) bankGroups.set(row.payout_id, []);
    bankGroups.get(row.payout_id).push(row.amount_cents);
  }
  const allIds = Array.from(new Set([...internalMap.keys(), ...bankGroups.keys()])).sort();
  const missing_in_bank = [];
  const unmatched_in_bank = [];
  const amount_mismatch = [];
  const duplicate_in_bank = [];

  for (const pid of allIds) {
    const bList = bankGroups.get(pid) || [];
    if (bList.length >= 2) {
      duplicate_in_bank.push(pid);
    } else if (bList.length === 0) {
      missing_in_bank.push(pid);
    } else if (!internalMap.has(pid)) {
      unmatched_in_bank.push(pid);
    } else if (internalMap.get(pid) !== bList[0]) {
      amount_mismatch.push(pid);
    }
  }
  return { missing_in_bank, unmatched_in_bank, amount_mismatch, duplicate_in_bank };
}
""",
                        "typescript": """function reconcileLedger(
  internalPayouts: Array<Record<string, any>>,
  bankStatements: Array<Record<string, any>>
): Record<string, string[]> {
  const internalMap = new Map<string, number>();
  for (const p of internalPayouts) {
    internalMap.set(p.payout_id, p.amount_cents);
  }
  const bankGroups = new Map<string, number[]>();
  for (const row of bankStatements) {
    const pid: string = row.payout_id;
    if (!bankGroups.has(pid)) bankGroups.set(pid, []);
    bankGroups.get(pid)!.push(row.amount_cents);
  }
  const idSet = new Set<string>();
  internalMap.forEach((_, k) => idSet.add(k));
  bankGroups.forEach((_, k) => idSet.add(k));
  const allIds = Array.from(idSet).sort();

  const missing_in_bank: string[] = [];
  const unmatched_in_bank: string[] = [];
  const amount_mismatch: string[] = [];
  const duplicate_in_bank: string[] = [];

  for (const pid of allIds) {
    const bList = bankGroups.get(pid) || [];
    if (bList.length >= 2) {
      duplicate_in_bank.push(pid);
    } else if (bList.length === 0) {
      missing_in_bank.push(pid);
    } else if (!internalMap.has(pid)) {
      unmatched_in_bank.push(pid);
    } else if (internalMap.get(pid) !== bList[0]) {
      amount_mismatch.push(pid);
    }
  }
  return { missing_in_bank, unmatched_in_bank, amount_mismatch, duplicate_in_bank };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "all_exception_categories_and_duplicate_precedence",
                            "args": [
                                [
                                    {"payout_id": "p1", "amount_cents": 500},
                                    {"payout_id": "p2", "amount_cents": 700},
                                    {"payout_id": "p3", "amount_cents": 300},
                                ],
                                [
                                    {"bank_tx_id": "b1", "payout_id": "p1", "amount_cents": 500},
                                    {"bank_tx_id": "b2", "payout_id": "p2", "amount_cents": 650},
                                    {"bank_tx_id": "b3", "payout_id": "p4", "amount_cents": 100},
                                    {"bank_tx_id": "b4", "payout_id": "p4", "amount_cents": 100},
                                ],
                            ],
                            "expected": {
                                "missing_in_bank": ["p3"],
                                "unmatched_in_bank": [],
                                "amount_mismatch": ["p2"],
                                "duplicate_in_bank": ["p4"],
                            },
                        },
                        {
                            "name": "unmatched_and_duplicate_known_payout",
                            "args": [
                                [
                                    {"payout_id": "p10", "amount_cents": 1000},
                                ],
                                [
                                    {"bank_tx_id": "b1", "payout_id": "p10", "amount_cents": 900},
                                    {"bank_tx_id": "b2", "payout_id": "p10", "amount_cents": 1000},
                                    {"bank_tx_id": "b3", "payout_id": "p_ghost", "amount_cents": 250},
                                ],
                            ],
                            "expected": {
                                "missing_in_bank": [],
                                "unmatched_in_bank": ["p_ghost"],
                                "amount_mismatch": [],
                                "duplicate_in_bank": ["p10"],
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "fully_reconciled_clean",
                            "args": [
                                [{"payout_id": "a", "amount_cents": 100}, {"payout_id": "b", "amount_cents": 200}],
                                [{"bank_tx_id": "t1", "payout_id": "b", "amount_cents": 200}, {"bank_tx_id": "t2", "payout_id": "a", "amount_cents": 100}],
                            ],
                            "expected": {
                                "missing_in_bank": [],
                                "unmatched_in_bank": [],
                                "amount_mismatch": [],
                                "duplicate_in_bank": [],
                            },
                        },
                        {
                            "name": "empty_inputs_and_sorting",
                            "args": [
                                [{"payout_id": "p9", "amount_cents": 10}, {"payout_id": "p2", "amount_cents": 20}],
                                [{"bank_tx_id": "b1", "payout_id": "u2", "amount_cents": 5}, {"bank_tx_id": "b2", "payout_id": "u1", "amount_cents": 5}],
                            ],
                            "expected": {
                                "missing_in_bank": ["p2", "p9"],
                                "unmatched_in_bank": ["u1", "u2"],
                                "amount_mismatch": [],
                                "duplicate_in_bank": [],
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O((N + M) log(N + M))", "space": "O(N + M)"},
                    "hint_ladder": [
                        "Index `internal_payouts` by `payout_id -> amount_cents` and group `bank_statements` by `payout_id -> list[amount_cents]`.",
                        "Iterate over the sorted union of all `payout_id` keys so output arrays are naturally sorted.",
                        "Check `len(bank_rows) >= 2` first so duplicate payouts are never misclassified as unmatched or mismatched.",
                    ],
                    "hint_ladder_zh": [
                        "先建立内部打款映射 `payout_id -> amount_cents`，再将银行流水按 `payout_id` 分组聚合。",
                        "遍历两侧 `payout_id` 并集的排序结果，这样各类差异列表天然有序。",
                        "最先判断 `len(bank_rows) >= 2` 归入 `duplicate_in_bank`，避免与金额不符或单边账冲突。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Multi-Currency Fee-Adjusted Settlement & Anomaly Holding",
                    "title_zh": "Part 3：多币种费率清结算与异常交易风控拦截",
                    "prompt_markdown_en": """### Background
Your global settlement engine converts multi-currency transactions into USD cents, deducts platform processing fees on charges, and automatically holds suspicious or invalid transactions for manual compliance review.

### Problem Statement
Write `compute_settlement_batches(transactions, fx_rates_bps, fee_bps, anomaly_threshold_usd_cents)` (JS/TS: `computeSettlementBatches(...)`):
- `transactions`: list of dicts `{"tx_id": str, "merchant_id": str, "currency": str, "type": "CHARGE" | "REFUND", "amount_minor": int}`.
- `fx_rates_bps`: dict `{currency: rate_bps}` where 1 minor unit of `currency` equals `rate_bps / 10000` USD cents (e.g., `"USD": 10000`, `"EUR": 11000` for 1.10x, `"CAD": 7500` for 0.75x).
- `fee_bps`: non-negative integer platform fee in basis points (e.g., `250` = 2.50%).
- `anomaly_threshold_usd_cents`: positive integer threshold.

Processing rules per transaction (using **exact integer floor division** `// 10000` / `Math.floor(... / 10000)`):
1. **Anomaly check & hold** — flag `tx_id` in `"anomalies"` and **exclude it from settlement** if ANY of the following is true:
   - `amount_minor <= 0`, OR
   - `currency` is not in `fx_rates_bps` (or `fx_rates_bps[currency] <= 0`), OR
   - After converting `usd_cents = (amount_minor * fx_rates_bps[currency]) // 10000`, `usd_cents >= anomaly_threshold_usd_cents`.
2. **Settlement calculation** (for non-anomalous transactions):
   - If `type == "CHARGE"`:
     - `fee_cents = (usd_cents * fee_bps) // 10000`
     - Add `usd_cents` to merchant's `charge_usd_cents` and `fee_cents` to merchant's `fee_cents`.
   - If `type == "REFUND"`:
     - Processing fees are **not** rebated (`fee_cents = 0`).
     - Add `usd_cents` to merchant's `refund_usd_cents`.
   - Merchant's `net_payout_cents = charge_usd_cents - refund_usd_cents - fee_cents`.

Return:
```json
{
  "settlements": {
    "<merchant_id>": {
      "charge_usd_cents": int,
      "refund_usd_cents": int,
      "fee_cents": int,
      "net_payout_cents": int
    }
  },
  "anomalies": ["<sorted unique tx_id>", ...]
}
```
Only include merchants that had **at least one settled (non-anomalous) transaction** in `"settlements"`.

### Example
```text
fx_rates_bps = {"USD": 10000, "EUR": 11000}, fee_bps = 250, threshold = 100000
tx1 (m1, EUR, CHARGE, 10000) -> usd = 11000, fee = 275 -> settled
tx2 (m1, USD, REFUND, 2000)  -> usd = 2000,  fee = 0   -> settled
tx3 (m2, GBP, CHARGE, 5000)  -> unknown currency       -> anomaly (held)
Output:
  settlements: {"m1": {"charge_usd_cents": 11000, "refund_usd_cents": 2000, "fee_cents": 275, "net_payout_cents": 8725}}
  anomalies: ["tx3"]
```""",
                    "prompt_markdown_zh": """### 背景
跨境清结算引擎需要将多币种交易统一折算为美元（美分）、扣除平台手续费，并将异常或高风险大额交易自动拦截挂起以供风控复核。

### 题目要求
实现 `compute_settlement_batches(transactions, fx_rates_bps, fee_bps, anomaly_threshold_usd_cents)`（JS/TS 为 `computeSettlementBatches(...)`）：
- `transactions`：`{"tx_id", "merchant_id", "currency", "type": "CHARGE" | "REFUND", "amount_minor": int}` 列表。
- `fx_rates_bps`：`{currency: rate_bps}`，表示 1 单位原币种最小单位折合 `rate_bps / 10000` 美分（例如 `"USD": 10000`，`"EUR": 11000`）。
- `fee_bps`：平台手续费基点（如 `250` 表示 2.50%）。
- `anomaly_threshold_usd_cents`：大额风控阈值（美分）。

逐笔处理规则（统一使用**整数向下取整** `// 10000` 或 `Math.floor(... / 10000)`）：
1. **异常拦截**：满足以下任一条件时，将 `tx_id` 写入 `"anomalies"` 且**不计入清结算**：
   - `amount_minor <= 0`；
   - `currency` 不在 `fx_rates_bps` 中或汇率 `<= 0`；
   - 折算 `usd_cents = (amount_minor * fx_rates_bps[currency]) // 10000` 后满足 `usd_cents >= anomaly_threshold_usd_cents`。
2. **正常清结算**：
   - `"CHARGE"`：计算 `fee_cents = (usd_cents * fee_bps) // 10000`，累加至商户的 `charge_usd_cents` 与 `fee_cents`。
   - `"REFUND"`：不退还手续费（`fee_cents = 0`），累加至 `refund_usd_cents`。
   - `net_payout_cents = charge_usd_cents - refund_usd_cents - fee_cents`。

返回 `{"settlements": {merchant_id: {...}}, "anomalies": 排序后的异常 tx_id 列表}`。仅在 `"settlements"` 中保留**至少有一笔正常结算交易**的商户。""",
                    "glossary_en": {
                        "basis point (bps)": "One hundredth of one percent (1 bps = 0.01%, so 10000 bps = 100%).",
                        "anomaly hold": "Quarantining suspicious or invalid transactions out of automated settlement batches pending manual review.",
                    },
                    "glossary_zh": {
                        "基点 (Basis Point, bps)": "万分之一（1 bps = 0.01%，10000 bps = 100%），常用于费率与汇率整数运算。",
                        "风控挂起 (Anomaly Hold)": "将异常或超限交易移出自动清结算批次，等待人工审核。",
                    },
                    "reading_traps": [
                        "Anomalous transactions (including >= threshold) must be excluded from merchant settlement totals",
                        "Compute fee_cents on each individual CHARGE transaction using integer floor division, not on the aggregated merchant sum",
                        "REFUND transactions do not rebate processing fees",
                    ],
                    "entry_function": {
                        "python": "compute_settlement_batches",
                        "javascript": "computeSettlementBatches",
                        "typescript": "computeSettlementBatches",
                    },
                    "starter_code": {
                        "python": """def compute_settlement_batches(
    transactions: list[dict],
    fx_rates_bps: dict[str, int],
    fee_bps: int,
    anomaly_threshold_usd_cents: int,
) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function computeSettlementBatches(transactions, fxRatesBps, feeBps, anomalyThresholdUsdCents) {
  // Write your solution here
}
""",
                        "typescript": """function computeSettlementBatches(
  transactions: Array<Record<string, any>>,
  fxRatesBps: Record<string, number>,
  feeBps: number,
  anomalyThresholdUsdCents: number
): Record<string, any> {
  // Write your solution here
  return { settlements: {}, anomalies: [] };
}
""",
                    },
                    "reference_solution": {
                        "python": """def compute_settlement_batches(
    transactions: list[dict],
    fx_rates_bps: dict[str, int],
    fee_bps: int,
    anomaly_threshold_usd_cents: int,
) -> dict:
    settlements: dict[str, dict[str, int]] = {}
    anomalies: set[str] = set()

    for tx in transactions:
        tx_id = tx["tx_id"]
        amt = int(tx["amount_minor"])
        cur = tx["currency"]
        rate = fx_rates_bps.get(cur, 0)
        if amt <= 0 or rate <= 0:
            anomalies.add(tx_id)
            continue

        usd_cents = (amt * rate) // 10000
        if usd_cents >= anomaly_threshold_usd_cents:
            anomalies.add(tx_id)
            continue

        mid = tx["merchant_id"]
        if mid not in settlements:
            settlements[mid] = {
                "charge_usd_cents": 0,
                "refund_usd_cents": 0,
                "fee_cents": 0,
                "net_payout_cents": 0,
            }
        bucket = settlements[mid]
        if tx["type"] == "CHARGE":
            fee = (usd_cents * fee_bps) // 10000
            bucket["charge_usd_cents"] += usd_cents
            bucket["fee_cents"] += fee
        elif tx["type"] == "REFUND":
            bucket["refund_usd_cents"] += usd_cents
        bucket["net_payout_cents"] = (
            bucket["charge_usd_cents"] - bucket["refund_usd_cents"] - bucket["fee_cents"]
        )

    return {
        "settlements": settlements,
        "anomalies": sorted(anomalies),
    }
""",
                        "javascript": """function computeSettlementBatches(transactions, fxRatesBps, feeBps, anomalyThresholdUsdCents) {
  const settlements = {};
  const anomalies = new Set();

  for (const tx of transactions) {
    const txId = tx.tx_id;
    const amt = tx.amount_minor;
    const rate = Object.prototype.hasOwnProperty.call(fxRatesBps, tx.currency) ? fxRatesBps[tx.currency] : 0;
    if (amt <= 0 || rate <= 0) {
      anomalies.add(txId);
      continue;
    }
    const usdCents = Math.floor((amt * rate) / 10000);
    if (usdCents >= anomalyThresholdUsdCents) {
      anomalies.add(txId);
      continue;
    }
    const mid = tx.merchant_id;
    if (!Object.prototype.hasOwnProperty.call(settlements, mid)) {
      settlements[mid] = {
        charge_usd_cents: 0,
        refund_usd_cents: 0,
        fee_cents: 0,
        net_payout_cents: 0,
      };
    }
    const bucket = settlements[mid];
    if (tx.type === "CHARGE") {
      const fee = Math.floor((usdCents * feeBps) / 10000);
      bucket.charge_usd_cents += usdCents;
      bucket.fee_cents += fee;
    } else if (tx.type === "REFUND") {
      bucket.refund_usd_cents += usdCents;
    }
    bucket.net_payout_cents = bucket.charge_usd_cents - bucket.refund_usd_cents - bucket.fee_cents;
  }

  return {
    settlements,
    anomalies: Array.from(anomalies).sort(),
  };
}
""",
                        "typescript": """function computeSettlementBatches(
  transactions: Array<Record<string, any>>,
  fxRatesBps: Record<string, number>,
  feeBps: number,
  anomalyThresholdUsdCents: number
): Record<string, any> {
  const settlements: Record<string, Record<string, number>> = {};
  const anomalies = new Set<string>();

  for (const tx of transactions) {
    const txId: string = tx.tx_id;
    const amt: number = tx.amount_minor;
    const rate: number = Object.prototype.hasOwnProperty.call(fxRatesBps, tx.currency) ? fxRatesBps[tx.currency] : 0;
    if (amt <= 0 || rate <= 0) {
      anomalies.add(txId);
      continue;
    }
    const usdCents = Math.floor((amt * rate) / 10000);
    if (usdCents >= anomalyThresholdUsdCents) {
      anomalies.add(txId);
      continue;
    }
    const mid: string = tx.merchant_id;
    if (!Object.prototype.hasOwnProperty.call(settlements, mid)) {
      settlements[mid] = {
        charge_usd_cents: 0,
        refund_usd_cents: 0,
        fee_cents: 0,
        net_payout_cents: 0,
      };
    }
    const bucket = settlements[mid];
    if (tx.type === "CHARGE") {
      const fee = Math.floor((usdCents * feeBps) / 10000);
      bucket.charge_usd_cents += usdCents;
      bucket.fee_cents += fee;
    } else if (tx.type === "REFUND") {
      bucket.refund_usd_cents += usdCents;
    }
    bucket.net_payout_cents = bucket.charge_usd_cents - bucket.refund_usd_cents - bucket.fee_cents;
  }

  return {
    settlements,
    anomalies: Array.from(anomalies).sort(),
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "multi_currency_and_unknown_currency_anomaly",
                            "args": [
                                [
                                    {"tx_id": "tx1", "merchant_id": "m1", "currency": "EUR", "type": "CHARGE", "amount_minor": 10000},
                                    {"tx_id": "tx2", "merchant_id": "m1", "currency": "USD", "type": "REFUND", "amount_minor": 2000},
                                    {"tx_id": "tx3", "merchant_id": "m2", "currency": "GBP", "type": "CHARGE", "amount_minor": 5000},
                                ],
                                {"USD": 10000, "EUR": 11000},
                                250,
                                100000,
                            ],
                            "expected": {
                                "settlements": {
                                    "m1": {
                                        "charge_usd_cents": 11000,
                                        "refund_usd_cents": 2000,
                                        "fee_cents": 275,
                                        "net_payout_cents": 8725,
                                    }
                                },
                                "anomalies": ["tx3"],
                            },
                        },
                        {
                            "name": "threshold_boundary_and_non_positive_amount",
                            "args": [
                                [
                                    {"tx_id": "t_hi", "merchant_id": "m1", "currency": "USD", "type": "CHARGE", "amount_minor": 50000},
                                    {"tx_id": "t_ok", "merchant_id": "m1", "currency": "CAD", "type": "CHARGE", "amount_minor": 1000},
                                    {"tx_id": "t_neg", "merchant_id": "m2", "currency": "USD", "type": "CHARGE", "amount_minor": -100},
                                    {"tx_id": "t_zero", "merchant_id": "m2", "currency": "USD", "type": "REFUND", "amount_minor": 0},
                                ],
                                {"USD": 10000, "CAD": 7500},
                                300,
                                50000,
                            ],
                            "expected": {
                                "settlements": {
                                    "m1": {
                                        "charge_usd_cents": 750,
                                        "refund_usd_cents": 0,
                                        "fee_cents": 22,
                                        "net_payout_cents": 728,
                                    }
                                },
                                "anomalies": ["t_hi", "t_neg", "t_zero"],
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "per_tx_floor_rounding_vs_aggregate",
                            "args": [
                                [
                                    {"tx_id": "c1", "merchant_id": "m1", "currency": "USD", "type": "CHARGE", "amount_minor": 333},
                                    {"tx_id": "c2", "merchant_id": "m1", "currency": "USD", "type": "CHARGE", "amount_minor": 333},
                                    {"tx_id": "c3", "merchant_id": "m1", "currency": "USD", "type": "CHARGE", "amount_minor": 334},
                                ],
                                {"USD": 10000},
                                290,
                                10000,
                            ],
                            "expected": {
                                "settlements": {
                                    "m1": {
                                        "charge_usd_cents": 1000,
                                        "refund_usd_cents": 0,
                                        "fee_cents": 27,
                                        "net_payout_cents": 973,
                                    }
                                },
                                "anomalies": [],
                            },
                        },
                        {
                            "name": "refund_only_negative_payout",
                            "args": [
                                [
                                    {"tx_id": "r1", "merchant_id": "m_ref", "currency": "EUR", "type": "REFUND", "amount_minor": 1000},
                                ],
                                {"EUR": 11500},
                                250,
                                50000,
                            ],
                            "expected": {
                                "settlements": {
                                    "m_ref": {
                                        "charge_usd_cents": 0,
                                        "refund_usd_cents": 1150,
                                        "fee_cents": 0,
                                        "net_payout_cents": -1150,
                                    }
                                },
                                "anomalies": [],
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Validate `amount_minor > 0` and currency rate `> 0` before computing `usd_cents`.",
                        "Check `usd_cents >= anomaly_threshold_usd_cents` before initializing the merchant entry in `settlements`.",
                        "Calculate `fee = (usd_cents * fee_bps) // 10000` per CHARGE transaction and keep `net_payout_cents = charge - refund - fee`.",
                    ],
                    "hint_ladder_zh": [
                        "先校验 `amount_minor > 0` 与汇率有效，再计算 `usd_cents`。",
                        "务必在创建商户结算桶之前完成大额阈值拦截，防止只有异常交易的商户出现在 `settlements` 中。",
                        "对每笔 `CHARGE` 单独用整除计算手续费，`REFUND` 不退手续费。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # BACKEND EXTRA 2 (Mid): Multi-Tenant LRU Cache with TTL & Prefix Invalidation
    # =========================================================================
    {
        "slug": "backend-cache-ttl-mid",
        "title": "Multi-Tenant LRU Cache with TTL & Prefix Invalidation",
        "domain": "backend",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Multi-Tenant LRU Cache with TTL & Prefix Invalidation",
            "title_zh": "多租户带 TTL 与前缀失效的 LRU 缓存引擎",
            "domain": "backend",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Implement progressive in-memory caching layers from lazy-TTL lookup to bounded LRU+TTL eviction and multi-tenant isolated quotas with prefix invalidation.",
            "summary_zh": "循序实现支持惰性过期的 TTL 缓存、容量受限的 LRU+TTL 淘汰引擎，以及带租户配额隔离、前缀批量失效与命中率统计的多租户缓存系统。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Cache Stampede, Penetration & Breakdown Defenses",
                    "topic_zh": "缓存雪崩、穿透与击穿的工程防护",
                    "prompt_en": "A hot product catalog key expires in Redis right during a flash sale, causing 5,000 concurrent app servers to miss cache and hammer Postgres simultaneously. How do you mitigate cache stampede (thundering herd), cache penetration (queries for non-existent IDs), and mass synchronized TTL expiration?",
                    "prompt_zh": "大促高峰期间某个热门商品缓存恰好过期，瞬间数千并发请求打穿到数据库。请分别说明针对缓存击穿（热点失效）、缓存穿透（查询不存在的 Key）以及缓存雪崩（大面积同时过期）的工程解决方案。",
                    "key_points": [
                        "Request coalescing (`singleflight`) or short-lived distributed mutex lock so only one worker recomputes on miss while others wait or serve stale",
                        "Probabilistic early refresh / background refresh-ahead before TTL elapses for hot keys",
                        "Negative caching (short-TTL sentinel for missing keys) and Bloom filters to block cache penetration",
                        "TTL jitter (randomized offset) to prevent synchronized expiration cascades (avalanche)",
                    ],
                    "follow_ups": [
                        "What are the downsides of negative caching if a previously non-existent user or SKU is newly created?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Eviction Policies & Namespace Prefix Invalidation at Scale",
                    "topic_zh": "缓存淘汰策略与大规模前缀失效方案",
                    "prompt_en": "In a shared Redis cluster serving hundreds of tenants, running `KEYS tenantA:*` to invalidate a tenant's namespace blocks the single-threaded event loop and spikes P99 latency. What O(1) or non-blocking patterns allow fast prefix/namespace invalidation, and how do LRU and LFU trade off for mixed workloads?",
                    "prompt_zh": "在多租户共享的 Redis 集群中，直接执行 `KEYS tenantA:*` 做前缀失效会阻塞单线程事件循环。有哪些 O(1) 或非阻塞架构可替代前缀扫描？同时对比 LRU 与 LFU 在混合访问模式下的权衡。",
                    "key_points": [
                        "Versioned namespace / generation token (`tenantA:v{gen}:key`): bump `gen` atomically in O(1) and let old keys expire lazily",
                        "Secondary index sets per tag or incremental `SCAN` + `UNLINK` (async deletion) when exact immediate reclamation is required",
                        "LRU is vulnerable to one-time sequential scan pollution; LFU / W-TinyLFU retains genuinely frequent items better",
                        "Per-tenant memory quotas prevent a noisy neighbor from evicting other tenants' working sets",
                    ],
                    "follow_ups": [
                        "How does lazy versioned invalidation affect Redis memory utilization before old keys hit their TTL?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: TTL Key-Value Cache with Lazy Expiration",
                    "title_zh": "Part 1：带惰性过期的 TTL 键值缓存",
                    "prompt_markdown_en": """### Background
You are building an in-memory cache engine that evaluates a deterministic stream of operations with integer timestamps.

### Problem Statement
Write `simulate_ttl_cache(ops)` (JS/TS: `simulateTtlCache(ops)`) that simulates a key-value cache with per-key TTL and returns a list of outputs produced by all `"GET"` operations in order.

`ops` is ordered by non-decreasing integer timestamp `ts`. Supported operations:
- `["SET", key, value, ttl, ts]`:
  - If `ttl <= 0`, the entry is immediately expired: remove `key` if it currently exists, and do not store it.
  - Otherwise, store `key -> value` with expiration time `expires_at = ts + ttl` (overwriting any previous value and expiration for `key`).
  - Emits no output.
- `["GET", key, ts]`:
  - If `key` exists and `ts < expires_at`, append `value` to results.
  - Otherwise (missing, or expired because `ts >= expires_at`), lazily delete `key` if present and append `None` (`null` in JS/TS).
- `["DEL", key, ts]`:
  - Delete `key` if present. Emits no output.

### Constraints & Notes
- Expiration boundary is **exclusive of `expires_at`**: a key set at `ts=10` with `ttl=5` is live at `ts=14` and **expired** at `ts=15`.
- Values may be strings or integers (never `None`/`null`).

### Example
```text
ops = [
  ["SET", "a", "v1", 10, 100],
  ["GET", "a", 109],
  ["GET", "a", 110],
  ["SET", "b", "v2", 5, 110],
  ["DEL", "b", 112],
  ["GET", "b", 113]
]
Output: ["v1", null, null]
```""",
                    "prompt_markdown_zh": """### 背景
我们需要实现一个可回放操作流的内存缓存引擎，支持每个 Key 独立 TTL 与读取时的惰性过期清理。

### 题目要求
实现 `simulate_ttl_cache(ops)`（JS/TS 为 `simulateTtlCache(ops)`），按顺序执行 `ops`（时间戳 `ts` 非递减），返回所有 `"GET"` 操作的结果列表：
- `["SET", key, value, ttl, ts]`：若 `ttl <= 0`，视作立即过期并删除已有 `key`；否则写入 `key -> value`，过期时间为 `expires_at = ts + ttl`（覆盖旧值与旧过期时间）。不产生输出。
- `["GET", key, ts]`：若 `key` 存在且 `ts < expires_at`，输出 `value`；否则（不存在或 `ts >= expires_at`）惰性删除该键并输出 `None`（JS/TS 为 `null`）。
- `["DEL", key, ts]`：删除 `key`（若存在）。不产生输出。

### 注意事项
- 过期边界为左闭右开 `[ts, ts + ttl)`：当 `ts == expires_at` 时已过期！""",
                    "glossary_en": {
                        "TTL (Time-To-Live)": "Duration in time units after which a cached entry is considered expired and invalid.",
                        "lazy expiration": "Checking and deleting expired keys on demand during access rather than via a background timer.",
                    },
                    "glossary_zh": {
                        "TTL（生存时间）": "缓存条目在被判定失效前的有效时长。",
                        "惰性过期 (Lazy Expiration)": "不在后台主动扫描，而是在访问该 Key 时按当前时间判断是否过期并清理。",
                    },
                    "reading_traps": [
                        "At exact boundary ts == expires_at the key IS expired (live iff ts < expires_at)",
                        "SET with ttl <= 0 must remove any previously stored live value for that key",
                        "Only GET operations append to the returned output list",
                    ],
                    "entry_function": {
                        "python": "simulate_ttl_cache",
                        "javascript": "simulateTtlCache",
                        "typescript": "simulateTtlCache",
                    },
                    "starter_code": {
                        "python": """def simulate_ttl_cache(ops: list[list]) -> list:
    # Write your solution here
    pass
""",
                        "javascript": """function simulateTtlCache(ops) {
  // Write your solution here
}
""",
                        "typescript": """function simulateTtlCache(ops: any[][]): any[] {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def simulate_ttl_cache(ops: list[list]) -> list:
    store: dict[str, tuple[object, int]] = {}
    out: list = []
    for op in ops:
        kind = op[0]
        if kind == "SET":
            _, key, val, ttl, ts = op
            if ttl <= 0:
                store.pop(key, None)
            else:
                store[key] = (val, ts + ttl)
        elif kind == "GET":
            _, key, ts = op
            entry = store.get(key)
            if entry is not None and ts < entry[1]:
                out.append(entry[0])
            else:
                store.pop(key, None)
                out.append(None)
        elif kind == "DEL":
            _, key, _ = op
            store.pop(key, None)
    return out
""",
                        "javascript": """function simulateTtlCache(ops) {
  const store = new Map();
  const out = [];
  for (const op of ops) {
    const kind = op[0];
    if (kind === "SET") {
      const [, key, val, ttl, ts] = op;
      if (ttl <= 0) {
        store.delete(key);
      } else {
        store.set(key, [val, ts + ttl]);
      }
    } else if (kind === "GET") {
      const [, key, ts] = op;
      const entry = store.get(key);
      if (entry !== undefined && ts < entry[1]) {
        out.push(entry[0]);
      } else {
        store.delete(key);
        out.push(null);
      }
    } else if (kind === "DEL") {
      store.delete(op[1]);
    }
  }
  return out;
}
""",
                        "typescript": """function simulateTtlCache(ops: any[][]): any[] {
  const store = new Map<string, [any, number]>();
  const out: any[] = [];
  for (const op of ops) {
    const kind: string = op[0];
    if (kind === "SET") {
      const key: string = op[1];
      const val: any = op[2];
      const ttl: number = op[3];
      const ts: number = op[4];
      if (ttl <= 0) {
        store.delete(key);
      } else {
        store.set(key, [val, ts + ttl]);
      }
    } else if (kind === "GET") {
      const key: string = op[1];
      const ts: number = op[2];
      const entry = store.get(key);
      if (entry !== undefined && ts < entry[1]) {
        out.push(entry[0]);
      } else {
        store.delete(key);
        out.push(null);
      }
    } else if (kind === "DEL") {
      store.delete(op[1]);
    }
  }
  return out;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "basic_ttl_boundary_and_del",
                            "args": [[
                                ["SET", "a", "v1", 10, 100],
                                ["GET", "a", 109],
                                ["GET", "a", 110],
                                ["SET", "b", "v2", 5, 110],
                                ["DEL", "b", 112],
                                ["GET", "b", 113],
                            ]],
                            "expected": ["v1", None, None],
                        },
                        {
                            "name": "overwrite_and_non_positive_ttl_deletes",
                            "args": [[
                                ["SET", "k", 42, 20, 0],
                                ["SET", "k", 99, 5, 10],
                                ["GET", "k", 14],
                                ["SET", "k", 100, 0, 14],
                                ["GET", "k", 14],
                            ]],
                            "expected": [99, None],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_ops_and_missing_keys",
                            "args": [[
                                ["GET", "missing", 0],
                                ["DEL", "missing", 1],
                            ]],
                            "expected": [None],
                        },
                        {
                            "name": "reinsert_after_expiry",
                            "args": [[
                                ["SET", "x", "old", 5, 10],
                                ["GET", "x", 15],
                                ["SET", "x", "new", 5, 15],
                                ["GET", "x", 19],
                                ["GET", "x", 20],
                            ]],
                            "expected": [None, "new", None],
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(K)"},
                    "hint_ladder": [
                        "Store `(value, ts + ttl)` in a hash map keyed by `key`.",
                        "On `GET`, verify `ts < expires_at` strictly; otherwise delete the stale entry and append `None`/`null`.",
                    ],
                    "hint_ladder_zh": [
                        "在哈希表中保存 `key -> (value, ts + ttl)`。",
                        "`GET` 时严格检查 `ts < expires_at`，否则删掉过期条目并记录 `None`/`null`。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Bounded-Capacity LRU Cache with TTL",
                    "title_zh": "Part 2：容量受限的 LRU + TTL 缓存淘汰引擎",
                    "prompt_markdown_en": """### Background
Unbounded caches quickly run out of RAM. We now add a strict `capacity` limit with Least Recently Used (LRU) eviction combined with TTL expiration.

### Problem Statement
Write `simulate_lru_ttl_cache(capacity, ops)` (JS/TS: `simulateLruTtlCache(capacity, ops)`) returning the list of results for all `"GET"` operations.

Operations (same format as Part 1, non-decreasing `ts`):
- `["SET", key, value, ttl, ts]`:
  1. First, purge **all expired entries** (`expires_at <= ts`) from the cache so expired keys never waste capacity or force eviction of live keys.
  2. If `ttl <= 0` or `capacity <= 0`, remove `key` if present and do not insert.
  3. If `key` is already in the cache (unexpired), update its `value` and `expires_at = ts + ttl`, and move `key` to **most recently used (MRU)**.
  4. If `key` is new: if the cache currently has `capacity` live entries, evict the **least recently used (LRU)** entry first; then insert `key` as **MRU**.
- `["GET", key, ts]`:
  - If `key` exists and `ts < expires_at`: move `key` to **MRU** and append `value`.
  - Otherwise (missing or expired — delete if expired): append `None` (`null`).
- `["DEL", key, ts]`: remove `key` if present.

### Constraints & Notes
- `capacity >= 0`.
- A `GET` miss (missing or expired) does not alter recency of other keys.

### Example
```text
capacity = 2
ops = [
  ["SET", "a", 1, 100, 0],
  ["SET", "b", 2, 100, 1],
  ["GET", "a", 2],           # returns 1; "a" becomes MRU, "b" is LRU
  ["SET", "c", 3, 100, 3],   # evicts "b"
  ["GET", "b", 4],           # returns null
  ["GET", "c", 4]            # returns 3
]
Output: [1, null, 3]
```""",
                    "prompt_markdown_zh": """### 背景
无界缓存很快会导致 OOM，我们需要引入容量上限 `capacity` 并结合 LRU 淘汰策略与 TTL 过期机制。

### 题目要求
实现 `simulate_lru_ttl_cache(capacity, ops)`（JS/TS 为 `simulateLruTtlCache(capacity, ops)`），返回全部 `"GET"` 的结果列表：
- `["SET", key, value, ttl, ts]`：
  1. **先清理所有已过期条目**（`expires_at <= ts`），避免过期键占用名额导致误淘汰活跃键。
  2. 若 `ttl <= 0` 或 `capacity <= 0`，仅删除可能存在的 `key`，不写入。
  3. 若 `key` 已存在且未过期，更新其 `value` 与 `expires_at = ts + ttl`，并置为**最近使用（MRU）**。
  4. 若 `key` 为新键且当前存活数 `== capacity`，先淘汰**最久未使用（LRU）**的键，再插入 `key` 为 MRU。
- `["GET", key, ts]`：命中未过期条目时将其移至 MRU 并返回 `value`；否则（缺失或过期则删除）返回 `None`/`null`。
- `["DEL", key, ts]`：若存在则删除。""",
                    "glossary_en": {
                        "LRU (Least Recently Used)": "Eviction policy discarding the item that has not been read or updated for the longest time.",
                        "MRU (Most Recently Used)": "The most freshly accessed or written entry, protected longest from eviction.",
                    },
                    "glossary_zh": {
                        "LRU（最久未使用）": "容量满时优先淘汰最长时间未被读取或更新的条目。",
                        "MRU（最近使用）": "刚刚被读取或写入的条目，位于淘汰队列尾部。",
                    },
                    "reading_traps": [
                        "Purge expired keys BEFORE checking capacity on SET so dead keys don't trigger eviction of live keys",
                        "Updating an existing key via SET refreshes its recency to MRU and does not trigger eviction",
                        "Handle capacity == 0 cleanly without crashing",
                    ],
                    "entry_function": {
                        "python": "simulate_lru_ttl_cache",
                        "javascript": "simulateLruTtlCache",
                        "typescript": "simulateLruTtlCache",
                    },
                    "starter_code": {
                        "python": """def simulate_lru_ttl_cache(capacity: int, ops: list[list]) -> list:
    # Write your solution here
    pass
""",
                        "javascript": """function simulateLruTtlCache(capacity, ops) {
  // Write your solution here
}
""",
                        "typescript": """function simulateLruTtlCache(capacity: number, ops: any[][]): any[] {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """from collections import OrderedDict


def simulate_lru_ttl_cache(capacity: int, ops: list[list]) -> list:
    cache: OrderedDict[str, tuple[object, int]] = OrderedDict()
    out: list = []

    def purge_expired(now: int) -> None:
        expired = [k for k, (_, exp) in cache.items() if exp <= now]
        for k in expired:
            del cache[k]

    for op in ops:
        kind = op[0]
        if kind == "SET":
            _, key, val, ttl, ts = op
            purge_expired(ts)
            if ttl <= 0 or capacity <= 0:
                cache.pop(key, None)
                continue
            if key in cache:
                cache[key] = (val, ts + ttl)
                cache.move_to_end(key)
            else:
                if len(cache) >= capacity:
                    cache.popitem(last=False)
                cache[key] = (val, ts + ttl)
        elif kind == "GET":
            _, key, ts = op
            entry = cache.get(key)
            if entry is not None and ts < entry[1]:
                cache.move_to_end(key)
                out.append(entry[0])
            else:
                cache.pop(key, None)
                out.append(None)
        elif kind == "DEL":
            _, key, _ = op
            cache.pop(key, None)

    return out
""",
                        "javascript": """function simulateLruTtlCache(capacity, ops) {
  const cache = new Map();
  const out = [];

  function purgeExpired(now) {
    for (const [k, entry] of Array.from(cache.entries())) {
      if (entry[1] <= now) cache.delete(k);
    }
  }

  for (const op of ops) {
    const kind = op[0];
    if (kind === "SET") {
      const [, key, val, ttl, ts] = op;
      purgeExpired(ts);
      if (ttl <= 0 || capacity <= 0) {
        cache.delete(key);
        continue;
      }
      if (cache.has(key)) {
        cache.delete(key);
        cache.set(key, [val, ts + ttl]);
      } else {
        if (cache.size >= capacity) {
          const lruKey = cache.keys().next().value;
          cache.delete(lruKey);
        }
        cache.set(key, [val, ts + ttl]);
      }
    } else if (kind === "GET") {
      const [, key, ts] = op;
      const entry = cache.get(key);
      if (entry !== undefined && ts < entry[1]) {
        cache.delete(key);
        cache.set(key, entry);
        out.push(entry[0]);
      } else {
        cache.delete(key);
        out.push(null);
      }
    } else if (kind === "DEL") {
      cache.delete(op[1]);
    }
  }
  return out;
}
""",
                        "typescript": """function simulateLruTtlCache(capacity: number, ops: any[][]): any[] {
  const cache = new Map<string, [any, number]>();
  const out: any[] = [];

  function purgeExpired(now: number): void {
    for (const [k, entry] of Array.from(cache.entries())) {
      if (entry[1] <= now) cache.delete(k);
    }
  }

  for (const op of ops) {
    const kind: string = op[0];
    if (kind === "SET") {
      const key: string = op[1];
      const val: any = op[2];
      const ttl: number = op[3];
      const ts: number = op[4];
      purgeExpired(ts);
      if (ttl <= 0 || capacity <= 0) {
        cache.delete(key);
        continue;
      }
      if (cache.has(key)) {
        cache.delete(key);
        cache.set(key, [val, ts + ttl]);
      } else {
        if (cache.size >= capacity) {
          const lruKey = cache.keys().next().value as string;
          cache.delete(lruKey);
        }
        cache.set(key, [val, ts + ttl]);
      }
    } else if (kind === "GET") {
      const key: string = op[1];
      const ts: number = op[2];
      const entry = cache.get(key);
      if (entry !== undefined && ts < entry[1]) {
        cache.delete(key);
        cache.set(key, entry);
        out.push(entry[0]);
      } else {
        cache.delete(key);
        out.push(null);
      }
    } else if (kind === "DEL") {
      cache.delete(op[1]);
    }
  }
  return out;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "basic_lru_eviction_after_get_refresh",
                            "args": [
                                2,
                                [
                                    ["SET", "a", 1, 100, 0],
                                    ["SET", "b", 2, 100, 1],
                                    ["GET", "a", 2],
                                    ["SET", "c", 3, 100, 3],
                                    ["GET", "b", 4],
                                    ["GET", "c", 4],
                                ],
                            ],
                            "expected": [1, None, 3],
                        },
                        {
                            "name": "expired_entry_reclaimed_before_evicting_live_key",
                            "args": [
                                2,
                                [
                                    ["SET", "short", "s", 5, 0],
                                    ["SET", "long", "l", 100, 1],
                                    ["SET", "new", "n", 100, 5],
                                    ["GET", "long", 6],
                                    ["GET", "new", 6],
                                    ["GET", "short", 6],
                                ],
                            ],
                            "expected": ["l", "n", None],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "zero_capacity_never_stores",
                            "args": [
                                0,
                                [
                                    ["SET", "a", 1, 50, 0],
                                    ["GET", "a", 1],
                                ],
                            ],
                            "expected": [None],
                        },
                        {
                            "name": "set_update_promotes_to_mru",
                            "args": [
                                2,
                                [
                                    ["SET", "a", 1, 50, 0],
                                    ["SET", "b", 2, 50, 1],
                                    ["SET", "a", 10, 50, 2],
                                    ["SET", "c", 3, 50, 3],
                                    ["GET", "a", 4],
                                    ["GET", "b", 4],
                                    ["GET", "c", 4],
                                ],
                            ],
                            "expected": [10, None, 3],
                        },
                    ],
                    "expected_complexity": {"time": "O(N * C) worst-case expiry sweep (O(1) per LRU move)", "space": "O(C)"},
                    "hint_ladder": [
                        "Use `OrderedDict` in Python (or insertion-ordered `Map` in JS/TS) to achieve O(1) LRU promotion and eviction.",
                        "Before evicting on `SET`, delete any entries whose `expires_at <= ts`.",
                        "When updating an existing key on `SET`, move it to the MRU end without evicting another key.",
                    ],
                    "hint_ladder_zh": [
                        "Python 可用 `OrderedDict`，JS/TS 可直接利用 `Map` 的插入顺序实现 O(1) 的 LRU 移动与淘汰。",
                        "`SET` 检查容量前先清理所有 `expires_at <= ts` 的过期键，避免误淘汰活跃键。",
                        "对已存在键执行 `SET` 时仅刷新值和 MRU 位置，不触发容量淘汰。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Multi-Tenant Quotas, Prefix Invalidation & Hit-Rate Metrics",
                    "title_zh": "Part 3：多租户配额隔离、前缀失效与命中率监控",
                    "prompt_markdown_en": """### Background
Production caching clusters host multiple tenants with strict per-tenant capacity quotas, namespace prefix invalidation (e.g. flushing `product:*` on catalog publish), and telemetry metrics.

### Problem Statement
Write `simulate_multitenant_cache(tenant_limits, ops)` (JS/TS: `simulateMultitenantCache(tenantLimits, ops)`):
- `tenant_limits`: dict `{tenant_id: capacity}` (any `tenant_id` absent from `tenant_limits` has capacity `0`).
- `ops`: chronologically ordered (non-decreasing `ts`):
  - `["SET", tenant_id, key, value, ttl, ts]`:
    - Operates solely within `tenant_id`'s isolated LRU+TTL cache (quota = `tenant_limits.get(tenant_id, 0)`).
    - First purge expired entries (`expires_at <= ts`) in `tenant_id`'s cache.
    - If `ttl <= 0` or `capacity <= 0`, delete `key` if present and return.
    - If `key` exists, update value/expiry and promote to MRU.
    - Otherwise, if tenant cache size `== capacity`, evict that tenant's LRU key and increment that tenant's `evictions` counter by `1`; then insert `key` as MRU.
  - `["GET", tenant_id, key, ts]`:
    - If `key` exists in `tenant_id`'s cache and `ts < expires_at`: promote to MRU, increment `hits` by `1`, append `value` to `results`.
    - Otherwise (missing or expired — delete if expired): increment `misses` by `1`, append `None` (`null`) to `results`.
  - `["INVALIDATE_PREFIX", tenant_id, prefix, ts]`:
    - Purge expired entries for `tenant_id` (`expires_at <= ts`), then delete every remaining live key in `tenant_id`'s namespace where `key.startswith(prefix)` (does NOT count as capacity `evictions` and does NOT affect other tenants).

Return:
```json
{
  "results": [...],
  "metrics": {
    "<tenant_id>": {
      "hits": int,
      "misses": int,
      "hit_rate_pct": int,
      "evictions": int
    }
  }
}
```
- `hit_rate_pct`: integer floor percentage `(hits * 100) // (hits + misses)` (or `0` if `hits + misses == 0`).
- Include every `tenant_id` from `tenant_limits` as well as any `tenant_id` appearing in `ops` in `"metrics"`.

### Example
```text
tenant_limits = {"t1": 2, "t2": 1}
ops = [
  ["SET", "t1", "user:1", "A", 100, 0],
  ["SET", "t1", "user:2", "B", 100, 1],
  ["SET", "t1", "cart:1", "C", 100, 2],      # evicts "user:1" (evictions=1)
  ["INVALIDATE_PREFIX", "t1", "user:", 3],   # deletes "user:2" (NOT an eviction)
  ["GET", "t1", "user:2", 4],                # miss
  ["GET", "t1", "cart:1", 4]                 # hit
]
Output:
  results: [null, "C"]
  metrics: {
    "t1": {"hits": 1, "misses": 1, "hit_rate_pct": 50, "evictions": 1},
    "t2": {"hits": 0, "misses": 0, "hit_rate_pct": 0, "evictions": 0}
  }
```""",
                    "prompt_markdown_zh": """### 背景
生产环境的多租户缓存集群需要为每个租户分配独立容量配额，支持按前缀批量失效（如发布商品目录时清理 `product:*`），并采集命中率与淘汰监控指标。

### 题目要求
实现 `simulate_multitenant_cache(tenant_limits, ops)`（JS/TS 为 `simulateMultitenantCache(tenantLimits, ops)`）：
- `tenant_limits`：`{tenant_id: capacity}`（未配置在其中的租户容量视为 `0`）。
- `ops`（时间戳 `ts` 非递减）：
  - `["SET", tenant_id, key, value, ttl, ts]`：仅操作该租户的独立 LRU+TTL 空间。先清理该租户已过期键；若 `ttl <= 0` 或容量 `<= 0` 则删除该键后返回；更新已有键不计淘汰；写入新键导致满容量驱逐最久未使用键时，该租户 `evictions += 1`。
  - `["GET", tenant_id, key, ts]`：命中未过期键时置为 MRU、`hits += 1`、输出 `value`；否则（过期则删）`misses += 1`、输出 `None`/`null`。
  - `["INVALIDATE_PREFIX", tenant_id, prefix, ts]`：先清理该租户已过期键，再删除该租户下所有以 `prefix` 开头的键（不计入 `evictions`，也不影响其他租户）。

返回 `{"results": [...], "metrics": {tenant_id: {"hits", "misses", "hit_rate_pct", "evictions"}}}`：
- `hit_rate_pct = 0`（无请求时）或 `(hits * 100) // (hits + misses)`（向下取整整数百分比）。
- `metrics` 需包含 `tenant_limits` 中的全部租户以及 `ops` 中出现过的任意租户。""",
                    "glossary_en": {
                        "noisy neighbor": "A single tenant consuming disproportionate shared resources and degrading other tenants' performance.",
                        "prefix invalidation": "Deleting all cached keys sharing a common namespace prefix (e.g., `catalog:`).",
                    },
                    "glossary_zh": {
                        "吵闹邻居效应 (Noisy Neighbor)": "单个高流量租户挤占共享缓存配额，导致其他租户命中率骤降的现象。",
                        "前缀失效 (Prefix Invalidation)": "批量清除同一命名空间前缀下的所有缓存键。",
                    },
                    "reading_traps": [
                        "TTL expirations and INVALIDATE_PREFIX deletions do NOT increment the evictions counter — only capacity-driven LRU evictions do",
                        "Compute hit_rate_pct with integer floor division (hits * 100) // (hits + misses), returning 0 when hits + misses == 0",
                        "Include tenants from tenant_limits in metrics even if they had zero ops",
                    ],
                    "entry_function": {
                        "python": "simulate_multitenant_cache",
                        "javascript": "simulateMultitenantCache",
                        "typescript": "simulateMultitenantCache",
                    },
                    "starter_code": {
                        "python": """def simulate_multitenant_cache(tenant_limits: dict[str, int], ops: list[list]) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function simulateMultitenantCache(tenantLimits, ops) {
  // Write your solution here
}
""",
                        "typescript": """function simulateMultitenantCache(
  tenantLimits: Record<string, number>,
  ops: any[][]
): Record<string, any> {
  // Write your solution here
  return { results: [], metrics: {} };
}
""",
                    },
                    "reference_solution": {
                        "python": """from collections import OrderedDict


def simulate_multitenant_cache(tenant_limits: dict[str, int], ops: list[list]) -> dict:
    caches: dict[str, OrderedDict[str, tuple[object, int]]] = {}
    stats: dict[str, dict[str, int]] = {}

    def ensure_tenant(tid: str) -> None:
        if tid not in caches:
            caches[tid] = OrderedDict()
        if tid not in stats:
            stats[tid] = {"hits": 0, "misses": 0, "evictions": 0}

    for tid in tenant_limits:
        ensure_tenant(tid)

    def purge_expired(tid: str, now: int) -> None:
        c = caches[tid]
        expired = [k for k, (_, exp) in c.items() if exp <= now]
        for k in expired:
            del c[k]

    results: list = []
    for op in ops:
        kind = op[0]
        if kind == "SET":
            _, tid, key, val, ttl, ts = op
            ensure_tenant(tid)
            cap = tenant_limits.get(tid, 0)
            purge_expired(tid, ts)
            c = caches[tid]
            if ttl <= 0 or cap <= 0:
                c.pop(key, None)
                continue
            if key in c:
                c[key] = (val, ts + ttl)
                c.move_to_end(key)
            else:
                if len(c) >= cap:
                    c.popitem(last=False)
                    stats[tid]["evictions"] += 1
                c[key] = (val, ts + ttl)
        elif kind == "GET":
            _, tid, key, ts = op
            ensure_tenant(tid)
            c = caches[tid]
            entry = c.get(key)
            if entry is not None and ts < entry[1]:
                c.move_to_end(key)
                stats[tid]["hits"] += 1
                results.append(entry[0])
            else:
                c.pop(key, None)
                stats[tid]["misses"] += 1
                results.append(None)
        elif kind == "INVALIDATE_PREFIX":
            _, tid, prefix, ts = op
            ensure_tenant(tid)
            purge_expired(tid, ts)
            c = caches[tid]
            to_del = [k for k in c if k.startswith(prefix)]
            for k in to_del:
                del c[k]

    metrics: dict[str, dict[str, int]] = {}
    for tid, st in stats.items():
        total = st["hits"] + st["misses"]
        rate = (st["hits"] * 100) // total if total > 0 else 0
        metrics[tid] = {
            "hits": st["hits"],
            "misses": st["misses"],
            "hit_rate_pct": rate,
            "evictions": st["evictions"],
        }

    return {"results": results, "metrics": metrics}
""",
                        "javascript": """function simulateMultitenantCache(tenantLimits, ops) {
  const caches = new Map();
  const stats = new Map();

  function ensureTenant(tid) {
    if (!caches.has(tid)) caches.set(tid, new Map());
    if (!stats.has(tid)) stats.set(tid, { hits: 0, misses: 0, evictions: 0 });
  }

  for (const tid of Object.keys(tenantLimits)) {
    ensureTenant(tid);
  }

  function purgeExpired(tid, now) {
    const c = caches.get(tid);
    for (const [k, entry] of Array.from(c.entries())) {
      if (entry[1] <= now) c.delete(k);
    }
  }

  const results = [];
  for (const op of ops) {
    const kind = op[0];
    if (kind === "SET") {
      const [, tid, key, val, ttl, ts] = op;
      ensureTenant(tid);
      const cap = Object.prototype.hasOwnProperty.call(tenantLimits, tid) ? tenantLimits[tid] : 0;
      purgeExpired(tid, ts);
      const c = caches.get(tid);
      if (ttl <= 0 || cap <= 0) {
        c.delete(key);
        continue;
      }
      if (c.has(key)) {
        c.delete(key);
        c.set(key, [val, ts + ttl]);
      } else {
        if (c.size >= cap) {
          const lruKey = c.keys().next().value;
          c.delete(lruKey);
          stats.get(tid).evictions += 1;
        }
        c.set(key, [val, ts + ttl]);
      }
    } else if (kind === "GET") {
      const [, tid, key, ts] = op;
      ensureTenant(tid);
      const c = caches.get(tid);
      const entry = c.get(key);
      if (entry !== undefined && ts < entry[1]) {
        c.delete(key);
        c.set(key, entry);
        stats.get(tid).hits += 1;
        results.push(entry[0]);
      } else {
        c.delete(key);
        stats.get(tid).misses += 1;
        results.push(null);
      }
    } else if (kind === "INVALIDATE_PREFIX") {
      const [, tid, prefix, ts] = op;
      ensureTenant(tid);
      purgeExpired(tid, ts);
      const c = caches.get(tid);
      for (const k of Array.from(c.keys())) {
        if (k.startsWith(prefix)) c.delete(k);
      }
    }
  }

  const metrics = {};
  for (const [tid, st] of Array.from(stats.entries())) {
    const total = st.hits + st.misses;
    const rate = total > 0 ? Math.floor((st.hits * 100) / total) : 0;
    metrics[tid] = {
      hits: st.hits,
      misses: st.misses,
      hit_rate_pct: rate,
      evictions: st.evictions,
    };
  }
  return { results, metrics };
}
""",
                        "typescript": """function simulateMultitenantCache(
  tenantLimits: Record<string, number>,
  ops: any[][]
): Record<string, any> {
  const caches = new Map<string, Map<string, [any, number]>>();
  const stats = new Map<string, { hits: number; misses: number; evictions: number }>();

  function ensureTenant(tid: string): void {
    if (!caches.has(tid)) caches.set(tid, new Map<string, [any, number]>());
    if (!stats.has(tid)) stats.set(tid, { hits: 0, misses: 0, evictions: 0 });
  }

  for (const tid of Object.keys(tenantLimits)) {
    ensureTenant(tid);
  }

  function purgeExpired(tid: string, now: number): void {
    const c = caches.get(tid)!;
    for (const [k, entry] of Array.from(c.entries())) {
      if (entry[1] <= now) c.delete(k);
    }
  }

  const results: any[] = [];
  for (const op of ops) {
    const kind: string = op[0];
    if (kind === "SET") {
      const tid: string = op[1];
      const key: string = op[2];
      const val: any = op[3];
      const ttl: number = op[4];
      const ts: number = op[5];
      ensureTenant(tid);
      const cap: number = Object.prototype.hasOwnProperty.call(tenantLimits, tid) ? tenantLimits[tid] : 0;
      purgeExpired(tid, ts);
      const c = caches.get(tid)!;
      if (ttl <= 0 || cap <= 0) {
        c.delete(key);
        continue;
      }
      if (c.has(key)) {
        c.delete(key);
        c.set(key, [val, ts + ttl]);
      } else {
        if (c.size >= cap) {
          const lruKey = c.keys().next().value as string;
          c.delete(lruKey);
          stats.get(tid)!.evictions += 1;
        }
        c.set(key, [val, ts + ttl]);
      }
    } else if (kind === "GET") {
      const tid: string = op[1];
      const key: string = op[2];
      const ts: number = op[3];
      ensureTenant(tid);
      const c = caches.get(tid)!;
      const entry = c.get(key);
      if (entry !== undefined && ts < entry[1]) {
        c.delete(key);
        c.set(key, entry);
        stats.get(tid)!.hits += 1;
        results.push(entry[0]);
      } else {
        c.delete(key);
        stats.get(tid)!.misses += 1;
        results.push(null);
      }
    } else if (kind === "INVALIDATE_PREFIX") {
      const tid: string = op[1];
      const prefix: string = op[2];
      const ts: number = op[3];
      ensureTenant(tid);
      purgeExpired(tid, ts);
      const c = caches.get(tid)!;
      for (const k of Array.from(c.keys())) {
        if (k.startsWith(prefix)) c.delete(k);
      }
    }
  }

  const metrics: Record<string, Record<string, number>> = {};
  for (const [tid, st] of Array.from(stats.entries())) {
    const total = st.hits + st.misses;
    const rate = total > 0 ? Math.floor((st.hits * 100) / total) : 0;
    metrics[tid] = {
      hits: st.hits,
      misses: st.misses,
      hit_rate_pct: rate,
      evictions: st.evictions,
    };
  }
  return { results, metrics };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "tenant_isolation_prefix_invalidation_and_metrics",
                            "args": [
                                {"t1": 2, "t2": 1},
                                [
                                    ["SET", "t1", "user:1", "A", 100, 0],
                                    ["SET", "t1", "user:2", "B", 100, 1],
                                    ["SET", "t1", "cart:1", "C", 100, 2],
                                    ["INVALIDATE_PREFIX", "t1", "user:", 3],
                                    ["GET", "t1", "user:2", 4],
                                    ["GET", "t1", "cart:1", 4],
                                ],
                            ],
                            "expected": {
                                "results": [None, "C"],
                                "metrics": {
                                    "t1": {"hits": 1, "misses": 1, "hit_rate_pct": 50, "evictions": 1},
                                    "t2": {"hits": 0, "misses": 0, "hit_rate_pct": 0, "evictions": 0},
                                },
                            },
                        },
                        {
                            "name": "cross_tenant_isolation_and_floor_hit_rate",
                            "args": [
                                {"t1": 2, "t2": 2},
                                [
                                    ["SET", "t1", "p:1", "t1_val", 50, 0],
                                    ["SET", "t2", "p:1", "t2_val", 50, 0],
                                    ["INVALIDATE_PREFIX", "t1", "p:", 1],
                                    ["GET", "t1", "p:1", 2],
                                    ["GET", "t2", "p:1", 2],
                                    ["GET", "t2", "p:1", 3],
                                    ["GET", "t2", "missing", 3],
                                ],
                            ],
                            "expected": {
                                "results": [None, "t2_val", "t2_val", None],
                                "metrics": {
                                    "t1": {"hits": 0, "misses": 1, "hit_rate_pct": 0, "evictions": 0},
                                    "t2": {"hits": 2, "misses": 1, "hit_rate_pct": 66, "evictions": 0},
                                },
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "unconfigured_tenant_has_zero_quota",
                            "args": [
                                {"t1": 1},
                                [
                                    ["SET", "ghost", "k", "v", 10, 0],
                                    ["GET", "ghost", "k", 1],
                                    ["SET", "t1", "a", 1, 5, 0],
                                    ["SET", "t1", "b", 2, 10, 5],
                                    ["GET", "t1", "b", 6],
                                ],
                            ],
                            "expected": {
                                "results": [None, 2],
                                "metrics": {
                                    "t1": {"hits": 1, "misses": 0, "hit_rate_pct": 100, "evictions": 0},
                                    "ghost": {"hits": 0, "misses": 1, "hit_rate_pct": 0, "evictions": 0},
                                },
                            },
                        },
                        {
                            "name": "empty_prefix_invalidates_all_live_keys_in_tenant",
                            "args": [
                                {"t1": 3},
                                [
                                    ["SET", "t1", "a", 1, 50, 0],
                                    ["SET", "t1", "b", 2, 50, 1],
                                    ["INVALIDATE_PREFIX", "t1", "", 2],
                                    ["GET", "t1", "a", 3],
                                    ["GET", "t1", "b", 3],
                                ],
                            ],
                            "expected": {
                                "results": [None, None],
                                "metrics": {
                                    "t1": {"hits": 0, "misses": 2, "hit_rate_pct": 0, "evictions": 0},
                                },
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N * C_max)", "space": "O(sum(C_t))"},
                    "hint_ladder": [
                        "Maintain one `OrderedDict` / `Map` and one stats record (`hits`, `misses`, `evictions`) per `tenant_id`.",
                        "Pre-initialize all keys from `tenant_limits` so idle tenants still appear in `metrics`.",
                        "Only increment `evictions` when removing an unexpired LRU entry because `len(cache) >= cap` during `SET`.",
                    ],
                    "hint_ladder_zh": [
                        "为每个租户维护独立的 `OrderedDict`/`Map` 与统计字典（`hits`/`misses`/`evictions`）。",
                        "提前为 `tenant_limits` 中的全部租户初始化统计结构，确保无操作租户也会输出。",
                        "仅在 `SET` 因容量满淘汰未过期 LRU 键时才将 `evictions` 加 1。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # BACKEND EXTRA 3 (Mid): Delayed Job Queue, Retry Backoff & Dead-Letter Scheduler
    # =========================================================================
    {
        "slug": "backend-job-queue-mid",
        "title": "Delayed Job Queue, Retry Backoff & Dead-Letter Scheduler",
        "domain": "backend",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Delayed Job Queue, Retry Backoff & Dead-Letter Scheduler",
            "title_zh": "延迟任务队列、退避重试与死信调度器",
            "domain": "backend",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Build a delayed priority job dispatcher, add exponential-backoff retry scheduling with dead-letter routing, and extend it to a fair multi-tenant concurrency-capped worker pool.",
            "summary_zh": "实现支持延迟触发与优先级的单机任务调度器、带指数退避重试与死信队列（DLQ）的任务执行引擎，以及多租户公平调度的并发受限工作池。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "At-Least-Once Delivery, Visibility Timeouts & Consumer Idempotency",
                    "topic_zh": "至少一次投递、可见性超时与消费者幂等设计",
                    "prompt_en": "In a distributed queue like SQS or Redis Streams, a worker leases a job with a 30-second visibility timeout, encounters a slow downstream API call that takes 45 seconds, and finishes just as a second worker picks up the redelivered message. How do you prevent duplicate side effects and choose or extend visibility timeouts safely?",
                    "prompt_zh": "在 SQS 或 Redis Streams 等分布式队列中，Worker 租借任务并设置了 30 秒可见性超时，但因下游慢调用耗时 45 秒，消息被重新投递给另一个 Worker 导致并发重复消费。如何避免重复副作用并安全管理可见性超时？",
                    "key_points": [
                        "At-least-once delivery is the practical default; consumers must be idempotent using a deduplication key / state-machine transition guard in the DB",
                        "Lease heartbeat / visibility timeout extension thread renews the lease while the worker is actively progressing",
                        "Use monotonic fencing tokens or optimistic version numbers so a zombie worker cannot overwrite newer state after losing its lease",
                        "Set bounded downstream RPC timeouts shorter than the lease window so hung calls fail fast instead of silently outliving the lease",
                    ],
                    "follow_ups": [
                        "Why is true end-to-end exactly-once delivery across a queue and an external HTTP API generally impossible without idempotency?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Poison Pills, Exponential Backoff with Jitter & DLQ Governance",
                    "topic_zh": "毒丸消息、带抖动指数退避与死信队列治理",
                    "prompt_en": "A malformed webhook payload crashes your worker parser on every attempt (a poison pill), while simultaneously a downstream database failover causes 10,000 legitimate jobs to fail transiently. How do you design retry policies, backoff with jitter, and Dead-Letter Queue (DLQ) replay tooling to handle both scenarios gracefully?",
                    "prompt_zh": "一方面畸形数据引发解析崩溃（毒丸消息），另一方面下游数据库切换导致上万条正常任务短暂失败。你如何设计重试分类、带抖动（Jitter）的指数退避以及死信队列（DLQ）告警与重放治理机制？",
                    "key_points": [
                        "Distinguish non-retryable permanent errors (4xx schema/validation errors -> route directly to DLQ) from retryable transient errors (5xx/timeouts)",
                        "Exponential backoff with full/decorrelated jitter spreads retry waves and prevents synchronized retry storms against a recovering dependency",
                        "Cap retries (`max_retries`) and route exhausted jobs to a DLQ with failure metadata (exception, attempt count, original timestamp) and alerting",
                        "Provide rate-limited, inspectable DLQ redrive tooling after fixing the bug so replay does not overwhelm live production traffic",
                    ],
                    "follow_ups": [
                        "How does a single tenant submitting 50,000 slow jobs starve other tenants in a naive FIFO queue, and how do you isolate them?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Priority & Delayed Job Dispatch Simulator",
                    "title_zh": "Part 1：带延迟时间与优先级的任务调度模拟器",
                    "prompt_markdown_en": """### Background
Your backend runs asynchronous jobs (sending emails, generating invoices, syncing webhooks) that become eligible at scheduled times and carry integer priorities.

### Problem Statement
Write `schedule_delayed_jobs(jobs)` (JS/TS: `scheduleDelayedJobs(jobs)`) to simulate a **single non-preemptive worker** starting idle at time `t = 0`.

Each job in `jobs` is a dict:
```json
{"job_id": "j1", "available_at": 5, "priority": 2, "duration": 4}
```
- Smaller `priority` integer means **higher urgency** (e.g., priority `1` runs before priority `2`).
- `available_at >= 0`, `duration > 0`, and all `job_id` strings are unique.

Scheduling rules:
1. Start at `now = 0`.
2. While unstarted jobs remain:
   - Consider all unstarted jobs with `available_at <= now`.
   - If none are ready, advance `now` to the earliest `available_at` among remaining unstarted jobs.
   - Among all ready jobs (`available_at <= now`), select the job minimizing `(priority, available_at, job_id)` (lowest priority int, then earliest `available_at`, then lexicographically smallest `job_id`).
   - Run the job to completion without preemption: `now = now + duration`, and record `job_id`.
3. Return the list of `job_id` strings in exact execution order.

### Example
```text
jobs = [
  {"job_id": "j1", "available_at": 0, "priority": 2, "duration": 5},
  {"job_id": "j2", "available_at": 2, "priority": 1, "duration": 3},
  {"job_id": "j3", "available_at": 4, "priority": 1, "duration": 2}
]
t=0: only j1 is ready -> run j1 [0, 5]
t=5: j2 (p=1, avail=2) and j3 (p=1, avail=4) are ready -> j2 wins on earlier available_at -> run j2 [5, 8]
t=8: run j3 [8, 10]
Output: ["j1", "j2", "j3"]
```""",
                    "prompt_markdown_zh": """### 背景
后台异步任务系统需要调度带有预定生效时间（延迟任务）和优先级的任务队列。

### 题目要求
实现 `schedule_delayed_jobs(jobs)`（JS/TS 为 `scheduleDelayedJobs(jobs)`），模拟从 `t = 0` 开始的**单 Worker 非抢占式**调度器。

每条任务为字典：`{"job_id": str, "available_at": int, "priority": int, "duration": int}`（`priority` 数值越小优先级越高，`duration > 0`，`job_id` 唯一）。

调度规则：
1. 初始时刻 `now = 0`。
2. 只要仍有未执行任务：
   - 收集所有 `available_at <= now` 的就绪任务；
   - 若当前无就绪任务，将 `now` 快进至剩余未执行任务中最小的 `available_at`；
   - 在全部就绪任务中，按 `(priority, available_at, job_id)` 升序选取最优任务并连续执行至结束（`now += duration`）。
3. 按实际执行顺序返回 `job_id` 列表。""",
                    "glossary_en": {
                        "non-preemptive": "Once a worker starts executing a job, it runs to completion before picking the next job.",
                        "delayed job": "A queued task scheduled to become eligible only once wall-clock time reaches `available_at`.",
                    },
                    "glossary_zh": {
                        "非抢占式调度 (Non-preemptive)": "任务一旦开始执行，不会被中途打断，必须运行完毕后才调度下一个任务。",
                        "延迟任务 (Delayed Job)": "进入队列后不会立即执行，而是等到指定时间戳 `available_at` 后才变为就绪态的任务。",
                    },
                    "reading_traps": [
                        "Input jobs are NOT guaranteed to be sorted by available_at",
                        "Lower priority integer means higher urgency (priority 1 beats priority 2)",
                        "When idle with no ready jobs, jump now forward to the next available_at rather than stepping by 1",
                    ],
                    "entry_function": {
                        "python": "schedule_delayed_jobs",
                        "javascript": "scheduleDelayedJobs",
                        "typescript": "scheduleDelayedJobs",
                    },
                    "starter_code": {
                        "python": """def schedule_delayed_jobs(jobs: list[dict]) -> list[str]:
    # Write your solution here
    pass
""",
                        "javascript": """function scheduleDelayedJobs(jobs) {
  // Write your solution here
}
""",
                        "typescript": """function scheduleDelayedJobs(jobs: Array<Record<string, any>>): string[] {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """import heapq


def schedule_delayed_jobs(jobs: list[dict]) -> list[str]:
    pending = sorted(jobs, key=lambda j: (j["available_at"], j["priority"], j["job_id"]))
    ready: list[tuple[int, int, str, int]] = []
    order: list[str] = []
    idx = 0
    n = len(pending)
    now = 0

    while idx < n or ready:
        if not ready and now < pending[idx]["available_at"]:
            now = pending[idx]["available_at"]
        while idx < n and pending[idx]["available_at"] <= now:
            j = pending[idx]
            heapq.heappush(ready, (j["priority"], j["available_at"], j["job_id"], j["duration"]))
            idx += 1
        _, _, jid, dur = heapq.heappop(ready)
        order.append(jid)
        now += dur

    return order
""",
                        "javascript": """function scheduleDelayedJobs(jobs) {
  const pending = jobs.slice().sort((a, b) => {
    if (a.available_at !== b.available_at) return a.available_at - b.available_at;
    if (a.priority !== b.priority) return a.priority - b.priority;
    return a.job_id < b.job_id ? -1 : a.job_id > b.job_id ? 1 : 0;
  });
  const ready = [];
  const order = [];
  let idx = 0;
  let now = 0;

  while (idx < pending.length || ready.length > 0) {
    if (ready.length === 0 && now < pending[idx].available_at) {
      now = pending[idx].available_at;
    }
    while (idx < pending.length && pending[idx].available_at <= now) {
      ready.push(pending[idx]);
      idx += 1;
    }
    let bestIdx = 0;
    for (let i = 1; i < ready.length; i++) {
      const cur = ready[i];
      const best = ready[bestIdx];
      if (
        cur.priority < best.priority ||
        (cur.priority === best.priority && cur.available_at < best.available_at) ||
        (cur.priority === best.priority && cur.available_at === best.available_at && cur.job_id < best.job_id)
      ) {
        bestIdx = i;
      }
    }
    const chosen = ready.splice(bestIdx, 1)[0];
    order.push(chosen.job_id);
    now += chosen.duration;
  }
  return order;
}
""",
                        "typescript": """function scheduleDelayedJobs(jobs: Array<Record<string, any>>): string[] {
  const pending = jobs.slice().sort((a, b) => {
    if (a.available_at !== b.available_at) return a.available_at - b.available_at;
    if (a.priority !== b.priority) return a.priority - b.priority;
    return a.job_id < b.job_id ? -1 : a.job_id > b.job_id ? 1 : 0;
  });
  const ready: Array<Record<string, any>> = [];
  const order: string[] = [];
  let idx = 0;
  let now = 0;

  while (idx < pending.length || ready.length > 0) {
    if (ready.length === 0 && now < pending[idx].available_at) {
      now = pending[idx].available_at;
    }
    while (idx < pending.length && pending[idx].available_at <= now) {
      ready.push(pending[idx]);
      idx += 1;
    }
    let bestIdx = 0;
    for (let i = 1; i < ready.length; i++) {
      const cur = ready[i];
      const best = ready[bestIdx];
      if (
        cur.priority < best.priority ||
        (cur.priority === best.priority && cur.available_at < best.available_at) ||
        (cur.priority === best.priority && cur.available_at === best.available_at && cur.job_id < best.job_id)
      ) {
        bestIdx = i;
      }
    }
    const chosen = ready.splice(bestIdx, 1)[0];
    order.push(chosen.job_id);
    now += chosen.duration;
  }
  return order;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "non_preemptive_priority_and_available_tiebreak",
                            "args": [[
                                {"job_id": "j1", "available_at": 0, "priority": 2, "duration": 5},
                                {"job_id": "j2", "available_at": 2, "priority": 1, "duration": 3},
                                {"job_id": "j3", "available_at": 4, "priority": 1, "duration": 2},
                            ]],
                            "expected": ["j1", "j2", "j3"],
                        },
                        {
                            "name": "idle_gap_and_unsorted_input_priority_override",
                            "args": [[
                                {"job_id": "low", "available_at": 10, "priority": 5, "duration": 4},
                                {"job_id": "high", "available_at": 10, "priority": 1, "duration": 2},
                                {"job_id": "mid", "available_at": 11, "priority": 2, "duration": 3},
                            ]],
                            "expected": ["high", "mid", "low"],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_jobs",
                            "args": [[]],
                            "expected": [],
                        },
                        {
                            "name": "full_tiebreak_by_job_id",
                            "args": [[
                                {"job_id": "b", "available_at": 3, "priority": 1, "duration": 1},
                                {"job_id": "a", "available_at": 3, "priority": 1, "duration": 1},
                                {"job_id": "c", "available_at": 3, "priority": 1, "duration": 1},
                            ]],
                            "expected": ["a", "b", "c"],
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Sort input jobs by `available_at` first so you can push newly ready jobs efficiently as `now` advances.",
                        "Use a min-heap (or priority queue) keyed by `(priority, available_at, job_id)`.",
                        "If the ready queue is empty while jobs remain, fast-forward `now = next_job.available_at`.",
                    ],
                    "hint_ladder_zh": [
                        "先按 `available_at` 对输入任务排序，随着时钟推进依次入队。",
                        "就绪队列按 `(priority, available_at, job_id)` 维护最小堆。",
                        "若就绪队列为空但还有未到达任务，直接把 `now` 跳转到下一任务的 `available_at`。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Exponential Backoff Retries & Dead-Letter Routing",
                    "title_zh": "Part 2：指数退避重试与死信队列（DLQ）路由",
                    "prompt_markdown_en": """### Background
External APIs fail transiently, and broken payloads fail permanently. We now add deterministic retry backoff and Dead-Letter Queue (DLQ) routing to the single non-preemptive worker from Part 1.

### Problem Statement
Write `simulate_retry_dlq(jobs, base_backoff, max_backoff)` (JS/TS: `simulateRetryDlq(jobs, baseBackoff, maxBackoff)`):

Each job dict has:
```json
{
  "job_id": "j1",
  "available_at": 0,
  "priority": 1,
  "duration": 3,
  "fail_count": 2,
  "max_retries": 3
}
```
- `fail_count >= 0`: number of initial attempts that fail before the job succeeds.
- `max_retries >= 0`: maximum number of **retries** allowed after the initial attempt (so a job can run at most `1 + max_retries` total attempts: 0-indexed attempts `0, 1, ..., max_retries`).
- Every attempt (whether it fails or succeeds) runs non-preemptively on the single worker for `duration` time units, finishing at `finish_time = start_time + duration`.

Outcome after finishing attempt `k` (0-indexed) at `finish_time`:
- If `k >= fail_count`: the attempt **succeeds**! Record `completed[job_id] = finish_time`.
- Else (`k < fail_count`), the attempt **fails**:
  - If `k < max_retries`: re-enqueue the job for retry attempt `k + 1` with:
    - `delay = min(max_backoff, base_backoff * (2 ** k))` (i.e. `base_backoff` after attempt 0 fails, `2 * base_backoff` after attempt 1 fails, `4 * base_backoff` after attempt 2 fails, capped at `max_backoff`),
    - new `available_at = finish_time + delay`, keeping the same `priority` and `duration`.
  - Else (`k == max_retries`, retries exhausted): route `job_id` to the **DLQ** (do not re-enqueue).

Scheduling tie-breaking is identical to Part 1: at `now` (starting at `0`), pick the ready job (`available_at <= now`) minimizing `(priority, available_at, job_id)` (jumping `now` forward to the earliest pending `available_at` whenever no job is ready).

Return:
```json
{
  "completed": {"<job_id>": finish_time_int},
  "dlq": ["<sorted dlq job_ids>"],
  "attempts": {"<job_id>": total_attempts_executed_int}
}
```

### Example
```text
jobs = [
  {"job_id": "ok", "available_at": 0, "priority": 1, "duration": 2, "fail_count": 1, "max_retries": 2},
  {"job_id": "bad", "available_at": 1, "priority": 2, "duration": 2, "fail_count": 5, "max_retries": 1}
]
base_backoff = 5, max_backoff = 10
- t=0: "ok" attempt 0 runs [0,2], fails -> retry at 2 + min(10, 5*1) = 7
- t=2: "bad" attempt 0 runs [2,4], fails -> retry at 4 + 5 = 9
- t=7: "ok" attempt 1 runs [7,9], succeeds -> completed["ok"] = 9 (2 attempts)
- t=9: "bad" attempt 1 runs [9,11], fails -> retries exhausted (k=1 == max_retries=1) -> DLQ (2 attempts)
Output: {"completed": {"ok": 9}, "dlq": ["bad"], "attempts": {"ok": 2, "bad": 2}}
```""",
                    "prompt_markdown_zh": """### 背景
在生产环境中，上游任务可能因瞬时故障需要退避重试，也可能因毒丸数据耗尽重试次数而进入死信队列（DLQ）。

### 题目要求
实现 `simulate_retry_dlq(jobs, base_backoff, max_backoff)`（JS/TS 为 `simulateRetryDlq`），在 Part 1 单 Worker 非抢占调度器基础上加入指数退避重试与死信队列路由。

每条任务包含：`job_id`、`available_at`、`priority`、`duration`、`fail_count`（前 `fail_count` 次尝试会失败）、`max_retries`（初次尝试之后最多允许的重试次数，总尝试上限为 `1 + max_retries`）。

第 `k` 次尝试（从 `0` 开始计数）在 `finish_time = start_time + duration` 结束后的处理：
- 若 `k >= fail_count`：执行成功，记录 `completed[job_id] = finish_time`。
- 若 `k < fail_count`：本次失败：
  - 若 `k < max_retries`：重新入队准备第 `k + 1` 次尝试，延迟 `delay = min(max_backoff, base_backoff * (2 ** k))`，新的 `available_at = finish_time + delay`；
  - 否则（`k == max_retries`）：重试耗尽，将 `job_id` 写入死信队列 `dlq`。

调度规则与 Part 1 相同（始终在就绪任务中选 `(priority, available_at, job_id)` 最小者）。返回：
`{"completed": {job_id: finish_time}, "dlq": 排序后的死信 job_id 列表, "attempts": {job_id: 实际执行总次数}}`。""",
                    "glossary_en": {
                        "exponential backoff": "Multiplying retry wait time by a power of 2 after each consecutive failure to avoid overloading a struggling downstream service.",
                        "Dead-Letter Queue (DLQ)": "A side queue holding messages that exceeded maximum retry attempts for inspection and offline remediation.",
                    },
                    "glossary_zh": {
                        "指数退避 (Exponential Backoff)": "每次失败后按 2 的幂次拉长重试等待时间并设置上限，避免重试风暴打垮下游。",
                        "死信队列 (DLQ)": "存放超过最大重试次数仍无法成功消费的消息，用于告警排查与后续重放。",
                    },
                    "reading_traps": [
                        "max_retries=0 still allows 1 initial attempt (attempt 0); max_retries=k allows 1 + k total attempts",
                        "Backoff delay is added to finish_time (start_time + duration), NOT start_time or previous available_at",
                        "Wait time uses 2**k where k=0 on the first failure (so first retry waits base_backoff, second waits 2*base_backoff)",
                    ],
                    "entry_function": {
                        "python": "simulate_retry_dlq",
                        "javascript": "simulateRetryDlq",
                        "typescript": "simulateRetryDlq",
                    },
                    "starter_code": {
                        "python": """def simulate_retry_dlq(jobs: list[dict], base_backoff: int, max_backoff: int) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function simulateRetryDlq(jobs, baseBackoff, maxBackoff) {
  // Write your solution here
}
""",
                        "typescript": """function simulateRetryDlq(
  jobs: Array<Record<string, any>>,
  baseBackoff: number,
  maxBackoff: number
): Record<string, any> {
  // Write your solution here
  return { completed: {}, dlq: [], attempts: {} };
}
""",
                    },
                    "reference_solution": {
                        "python": """import heapq


def simulate_retry_dlq(jobs: list[dict], base_backoff: int, max_backoff: int) -> dict:
    # future heap keyed by (available_at, priority, job_id, attempt_idx, job_dict)
    future: list[tuple[int, int, str, int, dict]] = []
    for j in jobs:
        heapq.heappush(future, (j["available_at"], j["priority"], j["job_id"], 0, j))

    # ready heap keyed by (priority, available_at, job_id, attempt_idx, job_dict)
    ready: list[tuple[int, int, str, int, dict]] = []
    completed: dict[str, int] = {}
    dlq: list[str] = []
    attempts: dict[str, int] = {}
    now = 0

    while future or ready:
        if not ready and now < future[0][0]:
            now = future[0][0]
        while future and future[0][0] <= now:
            avail, prio, jid, att, j = heapq.heappop(future)
            heapq.heappush(ready, (prio, avail, jid, att, j))

        prio, avail, jid, att, j = heapq.heappop(ready)
        attempts[jid] = attempts.get(jid, 0) + 1
        finish = now + j["duration"]
        now = finish

        if att >= j["fail_count"]:
            completed[jid] = finish
        elif att < j["max_retries"]:
            delay = min(max_backoff, base_backoff * (1 << att))
            heapq.heappush(future, (finish + delay, prio, jid, att + 1, j))
        else:
            dlq.append(jid)

    dlq.sort()
    return {"completed": completed, "dlq": dlq, "attempts": attempts}
""",
                        "javascript": """function simulateRetryDlq(jobs, baseBackoff, maxBackoff) {
  const future = jobs.map((j) => ({
    available_at: j.available_at,
    priority: j.priority,
    job_id: j.job_id,
    duration: j.duration,
    fail_count: j.fail_count,
    max_retries: j.max_retries,
    attempt: 0,
  }));
  const ready = [];
  const completed = {};
  const dlq = [];
  const attempts = {};
  let now = 0;

  while (future.length > 0 || ready.length > 0) {
    if (ready.length === 0) {
      let minAvail = future[0].available_at;
      for (let i = 1; i < future.length; i++) {
        if (future[i].available_at < minAvail) minAvail = future[i].available_at;
      }
      if (now < minAvail) now = minAvail;
    }
    for (let i = future.length - 1; i >= 0; i--) {
      if (future[i].available_at <= now) {
        ready.push(future[i]);
        future.splice(i, 1);
      }
    }
    let bestIdx = 0;
    for (let i = 1; i < ready.length; i++) {
      const a = ready[i];
      const b = ready[bestIdx];
      if (
        a.priority < b.priority ||
        (a.priority === b.priority && a.available_at < b.available_at) ||
        (a.priority === b.priority && a.available_at === b.available_at && a.job_id < b.job_id)
      ) {
        bestIdx = i;
      }
    }
    const item = ready.splice(bestIdx, 1)[0];
    attempts[item.job_id] = (attempts[item.job_id] || 0) + 1;
    const finish = now + item.duration;
    now = finish;

    if (item.attempt >= item.fail_count) {
      completed[item.job_id] = finish;
    } else if (item.attempt < item.max_retries) {
      const delay = Math.min(maxBackoff, baseBackoff * Math.pow(2, item.attempt));
      future.push({
        available_at: finish + delay,
        priority: item.priority,
        job_id: item.job_id,
        duration: item.duration,
        fail_count: item.fail_count,
        max_retries: item.max_retries,
        attempt: item.attempt + 1,
      });
    } else {
      dlq.push(item.job_id);
    }
  }

  dlq.sort();
  return { completed, dlq, attempts };
}
""",
                        "typescript": """function simulateRetryDlq(
  jobs: Array<Record<string, any>>,
  baseBackoff: number,
  maxBackoff: number
): Record<string, any> {
  interface JobState {
    available_at: number;
    priority: number;
    job_id: string;
    duration: number;
    fail_count: number;
    max_retries: number;
    attempt: number;
  }
  const future: JobState[] = jobs.map((j) => ({
    available_at: j.available_at,
    priority: j.priority,
    job_id: j.job_id,
    duration: j.duration,
    fail_count: j.fail_count,
    max_retries: j.max_retries,
    attempt: 0,
  }));
  const ready: JobState[] = [];
  const completed: Record<string, number> = {};
  const dlq: string[] = [];
  const attempts: Record<string, number> = {};
  let now = 0;

  while (future.length > 0 || ready.length > 0) {
    if (ready.length === 0) {
      let minAvail = future[0].available_at;
      for (let i = 1; i < future.length; i++) {
        if (future[i].available_at < minAvail) minAvail = future[i].available_at;
      }
      if (now < minAvail) now = minAvail;
    }
    for (let i = future.length - 1; i >= 0; i--) {
      if (future[i].available_at <= now) {
        ready.push(future[i]);
        future.splice(i, 1);
      }
    }
    let bestIdx = 0;
    for (let i = 1; i < ready.length; i++) {
      const a = ready[i];
      const b = ready[bestIdx];
      if (
        a.priority < b.priority ||
        (a.priority === b.priority && a.available_at < b.available_at) ||
        (a.priority === b.priority && a.available_at === b.available_at && a.job_id < b.job_id)
      ) {
        bestIdx = i;
      }
    }
    const item = ready.splice(bestIdx, 1)[0];
    attempts[item.job_id] = (attempts[item.job_id] || 0) + 1;
    const finish = now + item.duration;
    now = finish;

    if (item.attempt >= item.fail_count) {
      completed[item.job_id] = finish;
    } else if (item.attempt < item.max_retries) {
      const delay = Math.min(maxBackoff, baseBackoff * Math.pow(2, item.attempt));
      future.push({
        available_at: finish + delay,
        priority: item.priority,
        job_id: item.job_id,
        duration: item.duration,
        fail_count: item.fail_count,
        max_retries: item.max_retries,
        attempt: item.attempt + 1,
      });
    } else {
      dlq.push(item.job_id);
    }
  }

  dlq.sort();
  return { completed, dlq, attempts };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "retry_succeeds_while_poison_routes_to_dlq",
                            "args": [
                                [
                                    {"job_id": "ok", "available_at": 0, "priority": 1, "duration": 2, "fail_count": 1, "max_retries": 2},
                                    {"job_id": "bad", "available_at": 1, "priority": 2, "duration": 2, "fail_count": 5, "max_retries": 1},
                                ],
                                5,
                                10,
                            ],
                            "expected": {
                                "completed": {"ok": 9},
                                "dlq": ["bad"],
                                "attempts": {"ok": 2, "bad": 2},
                            },
                        },
                        {
                            "name": "backoff_cap_applied_on_third_retry",
                            "args": [
                                [
                                    {"job_id": "flaky", "available_at": 0, "priority": 1, "duration": 1, "fail_count": 3, "max_retries": 3},
                                ],
                                4,
                                10,
                            ],
                            "expected": {
                                "completed": {"flaky": 26},
                                "dlq": [],
                                "attempts": {"flaky": 4},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "zero_max_retries_dlqs_immediately_on_first_failure",
                            "args": [
                                [
                                    {"job_id": "p2", "available_at": 0, "priority": 1, "duration": 3, "fail_count": 1, "max_retries": 0},
                                    {"job_id": "p1", "available_at": 0, "priority": 1, "duration": 2, "fail_count": 1, "max_retries": 0},
                                ],
                                5,
                                20,
                            ],
                            "expected": {
                                "completed": {},
                                "dlq": ["p1", "p2"],
                                "attempts": {"p1": 1, "p2": 1},
                            },
                        },
                        {
                            "name": "retry_interleaves_with_other_ready_job",
                            "args": [
                                [
                                    {"job_id": "hi", "available_at": 0, "priority": 1, "duration": 2, "fail_count": 1, "max_retries": 2},
                                    {"job_id": "lo", "available_at": 1, "priority": 5, "duration": 4, "fail_count": 0, "max_retries": 0},
                                ],
                                3,
                                10,
                            ],
                            "expected": {
                                "completed": {"lo": 6, "hi": 8},
                                "dlq": [],
                                "attempts": {"hi": 2, "lo": 1},
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(A log N) where A = total attempts", "space": "O(N)"},
                    "hint_ladder": [
                        "Maintain two priority queues (or lists): `future` ordered by `available_at` and `ready` ordered by `(priority, available_at, job_id)`.",
                        "Track each job's 0-based `attempt` count; when `attempt < fail_count` and `attempt < max_retries`, push back into `future` at `finish + min(max_backoff, base_backoff * (2 ** attempt))`.",
                        "When `attempt < fail_count` and `attempt == max_retries`, append `job_id` to `dlq` and sort `dlq` at the end.",
                    ],
                    "hint_ladder_zh": [
                        "维护 `future`（按 `available_at` 排序）和 `ready`（按 `(priority, available_at, job_id)` 排序）两个队列。",
                        "记录每条任务当前的 0-based `attempt`：失败且未超 `max_retries` 时按 `finish + min(max_backoff, base_backoff * 2**attempt)` 放回 `future`。",
                        "达到 `max_retries` 仍失败则写入 `dlq`，最终返回排序后的 `dlq` 列表。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Fair Multi-Tenant Concurrency-Capped Worker Pool",
                    "title_zh": "Part 3：多租户公平调度的并发受限工作池",
                    "prompt_markdown_en": """### Background
To scale throughput without letting one noisy tenant monopolize the entire worker fleet, your scheduler manages `num_workers` parallel workers with a strict `tenant_concurrency_cap` and least-loaded-tenant fairness.

### Problem Statement
Write `schedule_fair_worker_pool(jobs, num_workers, tenant_concurrency_cap)` (JS/TS: `scheduleFairWorkerPool(jobs, numWorkers, tenantConcurrencyCap)`):
- `jobs`: list of dicts `{"job_id": str, "tenant_id": str, "available_at": int, "priority": int, "duration": int}` (`available_at >= 0`, `duration > 0`, unique `job_id`).
- `num_workers >= 1`: maximum jobs executing concurrently across the entire pool.
- `tenant_concurrency_cap >= 1`: maximum jobs belonging to the **same `tenant_id`** executing concurrently.

Discrete-event scheduling rules (starting at `t = 0`):
1. **Completions first**: Whenever `t` reaches the finish time of one or more running jobs, complete ALL jobs finishing at `t` (freeing their worker slots and decrementing their tenant's `in_flight` count) **before** dispatching any new jobs at `t`.
2. **Fair dispatch loop at `t`**: While `free_workers > 0` and at least one unstarted job is **eligible** (`available_at <= t` AND `in_flight[tenant_id] < tenant_concurrency_cap`):
   - Pick the eligible job minimizing `(in_flight[tenant_id], priority, available_at, job_id)` — **fewest currently running jobs for that tenant first**, then smallest `priority`, then earliest `available_at`, then lexicographically smallest `job_id`.
   - Start it immediately at `start_time = t`, `end_time = t + duration`, increment `in_flight[tenant_id]`, decrement `free_workers`, and append `[job_id, start_time, end_time]` to `timeline`.
   - Re-evaluate `in_flight` counts before picking the next job in the same tick `t`!
3. **Time advance**: If unstarted jobs remain and no eligible job can start right now, advance `t` to the earliest future event time among:
   - the earliest `end_time` of currently running jobs, AND
   - (only if `free_workers > 0`) the earliest `available_at > t` among unstarted jobs whose tenant currently has `in_flight[tenant_id] < tenant_concurrency_cap`.

Return:
```json
{
  "timeline": [["j1", 0, 5], ...],
  "makespan": 10
}
```
- `timeline` lists `[job_id, start_time, end_time]` in exact dispatch order.
- `makespan` is the maximum `end_time` across all jobs (`0` if `jobs` is empty).

### Example
```text
num_workers = 2, tenant_concurrency_cap = 2
jobs = [
  {"job_id": "a1", "tenant_id": "tA", "available_at": 0, "priority": 1, "duration": 4},
  {"job_id": "a2", "tenant_id": "tA", "available_at": 0, "priority": 1, "duration": 4},
  {"job_id": "b1", "tenant_id": "tB", "available_at": 0, "priority": 2, "duration": 3}
]
At t=0:
- Pick 1: both tA and tB have in_flight=0 -> a1 wins on priority 1 -> tA in_flight becomes 1
- Pick 2: tB has in_flight=0 < tA's in_flight=1 -> b1 beats a2 on fairness! -> tB in_flight becomes 1
At t=3: b1 finishes -> a2 starts [3, 7]
Output: {"timeline": [["a1", 0, 4], ["b1", 0, 3], ["a2", 3, 7]], "makespan": 7}
```""",
                    "prompt_markdown_zh": """### 背景
为提升吞吐并防止单个高负载租户垄断所有 Worker，调度器需要管理 `num_workers` 个并发 Worker，限制单租户并发上限 `tenant_concurrency_cap`，并优先照顾当前运行数最少的租户。

### 题目要求
实现 `schedule_fair_worker_pool(jobs, num_workers, tenant_concurrency_cap)`（JS/TS 为 `scheduleFairWorkerPool`）：
- `jobs`：`{"job_id", "tenant_id", "available_at", "priority", "duration"}` 列表。
- `num_workers >= 1`（全局并发上限），`tenant_concurrency_cap >= 1`（单租户并发上限）。

离散事件调度规则（从 `t = 0` 开始）：
1. **先释放完成任务**：在当前时刻 `t`，先结算所有 `end_time == t` 的运行中任务，归还 Worker 并减少对应租户的 `in_flight` 计数。
2. **公平派发循环**：只要仍有空闲 Worker 且存在**可调度任务**（`available_at <= t` 且 `in_flight[tenant_id] < tenant_concurrency_cap`）：
   - 按 `(in_flight[tenant_id], priority, available_at, job_id)` 升序选取任务（优先分配给当前并发最少的租户）；
   - 立即更新 `in_flight` 与空闲 Worker，并将 `[job_id, t, t + duration]` 追加到 `timeline`；同一时刻继续派发下一个任务时须使用更新后的 `in_flight`。
3. **时间推进**：若还有未开始任务但当前无法继续派发，将 `t` 推进到以下事件的最早时刻：运行中任务的最小 `end_time`，以及（仅当存在空闲 Worker 时）未开始任务中所属租户未达并发上限且 `available_at > t` 的最小到达时刻。

返回 `{"timeline": [[job_id, start, end], ...], "makespan": max_end_time}`（`timeline` 按派发顺序，`jobs` 为空时 `makespan = 0`）。""",
                    "glossary_en": {
                        "makespan": "Total elapsed wall-clock time from t=0 until the final job finishes.",
                        "fair queuing": "Scheduling policy preventing high-volume tenants from starving lower-volume tenants of worker capacity.",
                    },
                    "glossary_zh": {
                        "总完工时间 (Makespan)": "从 0 时刻开始直至最后一个任务全部完成的总耗时。",
                        "公平调度 (Fair Queuing)": "通过比较各租户当前在途并发数，防止大流量租户饿死小租户。",
                    },
                    "reading_traps": [
                        "Update in_flight[tenant_id] immediately after EACH dispatch within the same timestamp t so fairness takes effect across parallel workers at t",
                        "Always release all jobs finishing at time t before picking new jobs at time t",
                        "When all ready jobs are blocked by tenant_concurrency_cap, advance t to the next running job finish time or next eligible unblocked tenant arrival",
                    ],
                    "entry_function": {
                        "python": "schedule_fair_worker_pool",
                        "javascript": "scheduleFairWorkerPool",
                        "typescript": "scheduleFairWorkerPool",
                    },
                    "starter_code": {
                        "python": """def schedule_fair_worker_pool(
    jobs: list[dict], num_workers: int, tenant_concurrency_cap: int
) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function scheduleFairWorkerPool(jobs, numWorkers, tenantConcurrencyCap) {
  // Write your solution here
}
""",
                        "typescript": """function scheduleFairWorkerPool(
  jobs: Array<Record<string, any>>,
  numWorkers: number,
  tenantConcurrencyCap: number
): Record<string, any> {
  // Write your solution here
  return { timeline: [], makespan: 0 };
}
""",
                    },
                    "reference_solution": {
                        "python": """def schedule_fair_worker_pool(
    jobs: list[dict], num_workers: int, tenant_concurrency_cap: int
) -> dict:
    if not jobs:
        return {"timeline": [], "makespan": 0}

    unstarted = list(jobs)
    running: list[tuple[int, str]] = []  # (end_time, tenant_id)
    in_flight: dict[str, int] = {}
    timeline: list[list] = []
    makespan = 0
    t = 0

    while unstarted:
        # 1. Release all jobs finishing at or before t
        still_running: list[tuple[int, str]] = []
        for end_t, tid in running:
            if end_t <= t:
                in_flight[tid] -= 1
            else:
                still_running.append((end_t, tid))
        running = still_running

        # 2. Dispatch eligible jobs while workers are free
        while len(running) < num_workers:
            best_idx = -1
            best_key = None
            for i, j in enumerate(unstarted):
                if j["available_at"] > t:
                    continue
                tid = j["tenant_id"]
                cur_load = in_flight.get(tid, 0)
                if cur_load >= tenant_concurrency_cap:
                    continue
                key = (cur_load, j["priority"], j["available_at"], j["job_id"])
                if best_key is None or key < best_key:
                    best_key = key
                    best_idx = i
            if best_idx == -1:
                break
            chosen = unstarted.pop(best_idx)
            tid = chosen["tenant_id"]
            in_flight[tid] = in_flight.get(tid, 0) + 1
            end_t = t + chosen["duration"]
            running.append((end_t, tid))
            timeline.append([chosen["job_id"], t, end_t])
            if end_t > makespan:
                makespan = end_t

        if not unstarted:
            break

        # 3. Advance t to next meaningful event
        candidates: list[int] = []
        if running:
            candidates.append(min(end_t for end_t, _ in running))
        if len(running) < num_workers:
            for j in unstarted:
                if j["available_at"] > t and in_flight.get(j["tenant_id"], 0) < tenant_concurrency_cap:
                    candidates.append(j["available_at"])
        t = min(candidates)

    return {"timeline": timeline, "makespan": makespan}
""",
                        "javascript": """function scheduleFairWorkerPool(jobs, numWorkers, tenantConcurrencyCap) {
  if (!jobs.length) return { timeline: [], makespan: 0 };

  const unstarted = jobs.slice();
  let running = []; // { end_t, tenant_id }
  const inFlight = new Map();
  const timeline = [];
  let makespan = 0;
  let t = 0;

  while (unstarted.length > 0) {
    const stillRunning = [];
    for (const r of running) {
      if (r.end_t <= t) {
        inFlight.set(r.tenant_id, (inFlight.get(r.tenant_id) || 0) - 1);
      } else {
        stillRunning.push(r);
      }
    }
    running = stillRunning;

    while (running.length < numWorkers) {
      let bestIdx = -1;
      let bestLoad = 0;
      for (let i = 0; i < unstarted.length; i++) {
        const j = unstarted[i];
        if (j.available_at > t) continue;
        const load = inFlight.get(j.tenant_id) || 0;
        if (load >= tenantConcurrencyCap) continue;
        if (bestIdx === -1) {
          bestIdx = i;
          bestLoad = load;
        } else {
          const b = unstarted[bestIdx];
          if (
            load < bestLoad ||
            (load === bestLoad && j.priority < b.priority) ||
            (load === bestLoad && j.priority === b.priority && j.available_at < b.available_at) ||
            (load === bestLoad && j.priority === b.priority && j.available_at === b.available_at && j.job_id < b.job_id)
          ) {
            bestIdx = i;
            bestLoad = load;
          }
        }
      }
      if (bestIdx === -1) break;
      const chosen = unstarted.splice(bestIdx, 1)[0];
      inFlight.set(chosen.tenant_id, (inFlight.get(chosen.tenant_id) || 0) + 1);
      const endT = t + chosen.duration;
      running.push({ end_t: endT, tenant_id: chosen.tenant_id });
      timeline.push([chosen.job_id, t, endT]);
      if (endT > makespan) makespan = endT;
    }

    if (unstarted.length === 0) break;

    let nextT = Infinity;
    for (const r of running) {
      if (r.end_t < nextT) nextT = r.end_t;
    }
    if (running.length < numWorkers) {
      for (const j of unstarted) {
        if (j.available_at > t && (inFlight.get(j.tenant_id) || 0) < tenantConcurrencyCap) {
          if (j.available_at < nextT) nextT = j.available_at;
        }
      }
    }
    t = nextT;
  }

  return { timeline, makespan };
}
""",
                        "typescript": """function scheduleFairWorkerPool(
  jobs: Array<Record<string, any>>,
  numWorkers: number,
  tenantConcurrencyCap: number
): Record<string, any> {
  if (!jobs.length) return { timeline: [], makespan: 0 };

  const unstarted = jobs.slice();
  let running: Array<{ end_t: number; tenant_id: string }> = [];
  const inFlight = new Map<string, number>();
  const timeline: Array<[string, number, number]> = [];
  let makespan = 0;
  let t = 0;

  while (unstarted.length > 0) {
    const stillRunning: Array<{ end_t: number; tenant_id: string }> = [];
    for (const r of running) {
      if (r.end_t <= t) {
        inFlight.set(r.tenant_id, (inFlight.get(r.tenant_id) || 0) - 1);
      } else {
        stillRunning.push(r);
      }
    }
    running = stillRunning;

    while (running.length < numWorkers) {
      let bestIdx = -1;
      let bestLoad = 0;
      for (let i = 0; i < unstarted.length; i++) {
        const j = unstarted[i];
        if (j.available_at > t) continue;
        const load = inFlight.get(j.tenant_id) || 0;
        if (load >= tenantConcurrencyCap) continue;
        if (bestIdx === -1) {
          bestIdx = i;
          bestLoad = load;
        } else {
          const b = unstarted[bestIdx];
          if (
            load < bestLoad ||
            (load === bestLoad && j.priority < b.priority) ||
            (load === bestLoad && j.priority === b.priority && j.available_at < b.available_at) ||
            (load === bestLoad && j.priority === b.priority && j.available_at === b.available_at && j.job_id < b.job_id)
          ) {
            bestIdx = i;
            bestLoad = load;
          }
        }
      }
      if (bestIdx === -1) break;
      const chosen = unstarted.splice(bestIdx, 1)[0];
      inFlight.set(chosen.tenant_id, (inFlight.get(chosen.tenant_id) || 0) + 1);
      const endT: number = t + chosen.duration;
      running.push({ end_t: endT, tenant_id: chosen.tenant_id });
      timeline.push([chosen.job_id, t, endT]);
      if (endT > makespan) makespan = endT;
    }

    if (unstarted.length === 0) break;

    let nextT = Infinity;
    for (const r of running) {
      if (r.end_t < nextT) nextT = r.end_t;
    }
    if (running.length < numWorkers) {
      for (const j of unstarted) {
        if (j.available_at > t && (inFlight.get(j.tenant_id) || 0) < tenantConcurrencyCap) {
          if (j.available_at < nextT) nextT = j.available_at;
        }
      }
    }
    t = nextT;
  }

  return { timeline, makespan };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "fairness_beats_priority_for_second_worker",
                            "args": [
                                [
                                    {"job_id": "a1", "tenant_id": "tA", "available_at": 0, "priority": 1, "duration": 4},
                                    {"job_id": "a2", "tenant_id": "tA", "available_at": 0, "priority": 1, "duration": 4},
                                    {"job_id": "b1", "tenant_id": "tB", "available_at": 0, "priority": 2, "duration": 3},
                                ],
                                2,
                                2,
                            ],
                            "expected": {
                                "timeline": [["a1", 0, 4], ["b1", 0, 3], ["a2", 3, 7]],
                                "makespan": 7,
                            },
                        },
                        {
                            "name": "tenant_cap_blocks_second_same_tenant_until_completion",
                            "args": [
                                [
                                    {"job_id": "a1", "tenant_id": "tA", "available_at": 0, "priority": 1, "duration": 5},
                                    {"job_id": "a2", "tenant_id": "tA", "available_at": 0, "priority": 1, "duration": 2},
                                    {"job_id": "b1", "tenant_id": "tB", "available_at": 2, "priority": 5, "duration": 3},
                                ],
                                2,
                                1,
                            ],
                            "expected": {
                                "timeline": [["a1", 0, 5], ["b1", 2, 5], ["a2", 5, 7]],
                                "makespan": 7,
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_pool",
                            "args": [[], 3, 2],
                            "expected": {"timeline": [], "makespan": 0},
                        },
                        {
                            "name": "three_workers_delayed_burst_and_simultaneous_release",
                            "args": [
                                [
                                    {"job_id": "j1", "tenant_id": "t1", "available_at": 5, "priority": 1, "duration": 4},
                                    {"job_id": "j2", "tenant_id": "t1", "available_at": 5, "priority": 2, "duration": 4},
                                    {"job_id": "j3", "tenant_id": "t2", "available_at": 5, "priority": 1, "duration": 4},
                                    {"job_id": "j4", "tenant_id": "t1", "available_at": 6, "priority": 1, "duration": 2},
                                ],
                                3,
                                2,
                            ],
                            "expected": {
                                "timeline": [["j1", 5, 9], ["j3", 5, 9], ["j2", 5, 9], ["j4", 9, 11]],
                                "makespan": 11,
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N^2)", "space": "O(N)"},
                    "hint_ladder": [
                        "Model the simulation as a discrete-event loop advancing `t` to the next completion or eligible arrival.",
                        "Inside each tick `t`, first settle all jobs with `end_time <= t` so worker slots and `in_flight` counts are up to date.",
                        "Re-scan eligible jobs inside the `while len(running) < num_workers` loop because starting one job increments its tenant's `in_flight` immediately.",
                    ],
                    "hint_ladder_zh": [
                        "采用离散事件循环，每次将时间 `t` 推进到下一个任务结束时刻或可调度新任务到达时刻。",
                        "每个时刻 `t` 务必先释放所有 `end_time <= t` 的任务，再尝试派发新任务。",
                        "在 `while len(running) < num_workers` 内每派发一个任务就立即递增对应租户的 `in_flight`，确保公平性立即生效。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # BACKEND EXTRA 4 (Mid): Feature Flag Rule Engine & Progressive Traffic Rollout
    # =========================================================================
    {
        "slug": "backend-feature-flag-mid",
        "title": "Feature Flag Rule Engine & Progressive Traffic Rollout",
        "domain": "backend",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Feature Flag Rule Engine & Progressive Traffic Rollout",
            "title_zh": "特性开关规则引擎与灰度流量分配器",
            "domain": "backend",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Build a progressive feature-flag evaluation engine supporting ordered targeting rules, deterministic cross-language rollout bucketing, mutual-exclusion experiment groups, and prerequisite DAGs.",
            "summary_zh": "实现特性开关优先级定向规则引擎、跨语言确定性百分比灰度分桶算法，以及支持实验互斥组与前置依赖有向无环图（DAG）的多开关评估引擎。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Config Push vs Pull Architecture & SDK Resilience",
                    "topic_zh": "配置推拉模式权衡与客户端 SDK 容灾降级",
                    "prompt_en": "Your feature flag platform serves 2,000 backend microservices evaluating flags on every HTTP request. Compare polling a CDN JSON snapshot vs Server-Sent Events (SSE) / streaming push for flag updates, and explain how the in-process SDK stays reliable when the flag control plane suffers a complete outage.",
                    "prompt_zh": "特性开关平台服务 2000 个微服务实例且每次 HTTP 请求都需本地评估。对比 CDN 定时拉取（Pull）与 SSE/长连接推送（Push）两种配置分发架构，并说明当控制面完全宕机时，进程内 SDK 如何保障业务零中断？",
                    "key_points": [
                        "Evaluate flags strictly in-process from an immutable in-memory ruleset (sub-millisecond latency, zero network hop per request)",
                        "Streaming push (SSE/gRPC) delivers kill-switches in <1s, while CDN polling with ETag/If-None-Match provides cheap scalable fallback",
                        "Layer resilience: in-memory last-known-good snapshot -> local disk/Redis relay cache -> hardcoded safe fallback default in code",
                        "Bootstrap decoupling ensures new pods can start cleanly from an S3/CDN snapshot even if the flag admin API is down",
                    ],
                    "follow_ups": [
                        "How do you prevent a buggy flag rule published by a PM from taking down all 2,000 services simultaneously?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Deterministic Bucketing, Salt Rotation & Kill-Switch Reliability",
                    "topic_zh": "确定性分桶、分桶盐值与紧急熔断开关可靠性",
                    "prompt_en": "Why should percentage rollouts hash `(flag_key + salt + user_id)` rather than `hash(user_id) % 100` or calling `random()`? Also explain how increasing a rollout from 10% to 30% preserves stickiness, and what happens if two independent experiments accidentally share the same salt.",
                    "prompt_zh": "为什么灰度分桶要对 `(flag_key + salt + user_id)` 做确定性哈希，而不是直接 `hash(user_id) % 100` 或调用随机数？当灰度比例从 10% 扩量到 30% 时如何保持用户粘性，两个独立实验共用同一盐值又会产生什么统计偏差？",
                    "key_points": [
                        "Deterministic hashing eliminates database lookups while guaranteeing the same user sees the same variation across servers and requests",
                        "Monotonic threshold intervals `[0, p)` preserve stickiness on ramp-up (everyone in 0..9 stays enabled when ramping to 0..29)",
                        "Per-flag salts decorrelate experiments; sharing a salt causes the exact same cohort of users to always land in every beta test (selection bias / interaction effects)",
                        "Kill switches bypass targeting and bucketing at the very top of evaluation so faulty rollouts revert globally in seconds",
                    ],
                    "follow_ups": [
                        "When would you deliberately bucketing by `organization_id` instead of `user_id`?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Ordered Targeting Rule Engine",
                    "title_zh": "Part 1：特性开关定向规则评估引擎",
                    "prompt_markdown_en": """### Background
Feature flag SDKs evaluate a single flag's configuration locally against each user's ID and attribute map.

### Problem Statement
Write `evaluate_flag_rules(flag_config, users)` (JS/TS: `evaluateFlagRules(flagConfig, users)`) returning `{user_id: assigned_variation}`.

`flag_config` has the shape:
```json
{
  "enabled": true,
  "off_variation": "off",
  "allowlist": {"u_vip": "beta"},
  "rules": [
    {
      "conditions": [
        {"attr": "country", "op": "in", "value": ["US", "CA"]},
        {"attr": "tier", "op": "gte", "value": 2}
      ],
      "variation": "v2"
    }
  ],
  "default_variation": "v1"
}
```
Each item in `users` is `{"user_id": str, "attributes": dict}`.

Evaluation precedence for each user:
1. **Kill switch**: If `flag_config["enabled"]` is `False`, return `off_variation` immediately (overrides allowlist and rules!).
2. **Allowlist**: If `user_id` is present as a key in `flag_config["allowlist"]`, return `allowlist[user_id]`.
3. **Ordered rules**: Check each rule in `flag_config["rules"]` in order. A rule matches if **ALL** of its `conditions` evaluate to `True` (an empty `conditions` list matches every user). Return the `variation` of the **first** matching rule.
   - Supported condition operators (`op`):
     - `"eq"`: `user_val == cond["value"]`
     - `"neq"`: `user_val != cond["value"]`
     - `"in"`: `user_val` is contained in the list `cond["value"]`
     - `"gte"`: numeric `user_val >= cond["value"]`
     - `"lte"`: numeric `user_val <= cond["value"]`
   - **Missing attribute rule**: If `cond["attr"]` is **not** a key in `user["attributes"]` (or its value is `None`/`null`), the condition evaluates to **`False`** — even for `"neq"`!
4. **Fallback**: If no rule matched, return `default_variation`.

### Example
```text
enabled=True, off="off", allowlist={"u1": "vip"}, rules=[{country=="US" AND age>=18 -> "v2"}], default="v1"
u1 (country="JP")            -> "vip" (allowlist)
u2 (country="US", age=25)    -> "v2"  (rule 0)
u3 (country="US")            -> "v1"  (missing age -> rule 0 False -> fallback)
```""",
                    "prompt_markdown_zh": """### 背景
特性开关 SDK 需要在本地根据开关配置与用户属性，按严格优先级为每位用户计算命中的变体（variation）。

### 题目要求
实现 `evaluate_flag_rules(flag_config, users)`（JS/TS 为 `evaluateFlagRules`），返回 `{user_id: variation}`。

评估优先级如下：
1. **全局熔断开关**：若 `flag_config["enabled"]` 为 `False`，无视白名单与规则，所有用户直接返回 `off_variation`。
2. **白名单（Allowlist）**：若 `user_id` 在 `flag_config["allowlist"]` 键中，返回对应变体。
3. **有序定向规则（Rules）**：按顺序遍历 `rules`，返回**第一条所有 `conditions` 均为真**的规则对应的 `variation`（空条件列表视为匹配）。
   - 支持操作符：`"eq"`、`"neq"`、`"in"`（列表成员判断）、`"gte"`（数值 `>=`）、`"lte"`（数值 `<=`）。
   - **属性缺失陷阱**：若用户的 `attributes` 中缺少 `cond["attr"]`（或其值为 `None`/`null`），该条件一律判为 **`False`**（即使操作符是 `"neq"` 也是 `False`！）。
4. **默认兜底**：以上均未命中时返回 `default_variation`。""",
                    "glossary_en": {
                        "kill switch": "A top-level boolean toggle that instantaneously disables a feature for 100% of users.",
                        "targeting rule": "An ordered predicate matching user context attributes to a specific flag variation.",
                    },
                    "glossary_zh": {
                        "熔断开关 (Kill Switch)": "最高优先级的总开关，关闭后立即将全部流量切回安全变体。",
                        "定向规则 (Targeting Rule)": "按顺序求值的用户属性匹配条件，用于精细化放量。",
                    },
                    "reading_traps": [
                        "When enabled is False, even allowlisted users must receive off_variation",
                        "A missing or null attribute evaluates to False even for the 'neq' operator",
                        "First matching rule wins — do not let later rules overwrite an earlier match",
                    ],
                    "entry_function": {
                        "python": "evaluate_flag_rules",
                        "javascript": "evaluateFlagRules",
                        "typescript": "evaluateFlagRules",
                    },
                    "starter_code": {
                        "python": """def evaluate_flag_rules(flag_config: dict, users: list[dict]) -> dict[str, str]:
    # Write your solution here
    pass
""",
                        "javascript": """function evaluateFlagRules(flagConfig, users) {
  // Write your solution here
}
""",
                        "typescript": """function evaluateFlagRules(
  flagConfig: Record<string, any>,
  users: Array<Record<string, any>>
): Record<string, string> {
  // Write your solution here
  return {};
}
""",
                    },
                    "reference_solution": {
                        "python": """def evaluate_flag_rules(flag_config: dict, users: list[dict]) -> dict[str, str]:
    enabled = bool(flag_config.get("enabled", False))
    off_var = flag_config["off_variation"]
    allowlist = flag_config.get("allowlist") or {}
    rules = flag_config.get("rules") or []
    default_var = flag_config["default_variation"]

    def match_cond(attrs: dict, cond: dict) -> bool:
        attr = cond["attr"]
        if attr not in attrs or attrs[attr] is None:
            return False
        uval = attrs[attr]
        op = cond["op"]
        target = cond["value"]
        if op == "eq":
            return uval == target
        if op == "neq":
            return uval != target
        if op == "in":
            return uval in target
        if op == "gte":
            return isinstance(uval, (int, float)) and not isinstance(uval, bool) and uval >= target
        if op == "lte":
            return isinstance(uval, (int, float)) and not isinstance(uval, bool) and uval <= target
        return False

    result: dict[str, str] = {}
    for u in users:
        uid = u["user_id"]
        if not enabled:
            result[uid] = off_var
            continue
        if uid in allowlist:
            result[uid] = allowlist[uid]
            continue
        attrs = u.get("attributes") or {}
        assigned = default_var
        for rule in rules:
            conds = rule.get("conditions") or []
            if all(match_cond(attrs, c) for c in conds):
                assigned = rule["variation"]
                break
        result[uid] = assigned
    return result
""",
                        "javascript": """function evaluateFlagRules(flagConfig, users) {
  const enabled = Boolean(flagConfig.enabled);
  const offVar = flagConfig.off_variation;
  const allowlist = flagConfig.allowlist || {};
  const rules = flagConfig.rules || [];
  const defaultVar = flagConfig.default_variation;

  function matchCond(attrs, cond) {
    const attr = cond.attr;
    if (!Object.prototype.hasOwnProperty.call(attrs, attr) || attrs[attr] === null || attrs[attr] === undefined) {
      return false;
    }
    const uval = attrs[attr];
    const op = cond.op;
    const target = cond.value;
    if (op === "eq") return uval === target;
    if (op === "neq") return uval !== target;
    if (op === "in") return Array.isArray(target) && target.includes(uval);
    if (op === "gte") return typeof uval === "number" && uval >= target;
    if (op === "lte") return typeof uval === "number" && uval <= target;
    return false;
  }

  const result = {};
  for (const u of users) {
    const uid = u.user_id;
    if (!enabled) {
      result[uid] = offVar;
      continue;
    }
    if (Object.prototype.hasOwnProperty.call(allowlist, uid)) {
      result[uid] = allowlist[uid];
      continue;
    }
    const attrs = u.attributes || {};
    let assigned = defaultVar;
    for (const rule of rules) {
      const conds = rule.conditions || [];
      if (conds.every((c) => matchCond(attrs, c))) {
        assigned = rule.variation;
        break;
      }
    }
    result[uid] = assigned;
  }
  return result;
}
""",
                        "typescript": """function evaluateFlagRules(
  flagConfig: Record<string, any>,
  users: Array<Record<string, any>>
): Record<string, string> {
  const enabled = Boolean(flagConfig.enabled);
  const offVar: string = flagConfig.off_variation;
  const allowlist: Record<string, string> = flagConfig.allowlist || {};
  const rules: Array<Record<string, any>> = flagConfig.rules || [];
  const defaultVar: string = flagConfig.default_variation;

  function matchCond(attrs: Record<string, any>, cond: Record<string, any>): boolean {
    const attr: string = cond.attr;
    if (!Object.prototype.hasOwnProperty.call(attrs, attr) || attrs[attr] === null || attrs[attr] === undefined) {
      return false;
    }
    const uval = attrs[attr];
    const op: string = cond.op;
    const target = cond.value;
    if (op === "eq") return uval === target;
    if (op === "neq") return uval !== target;
    if (op === "in") return Array.isArray(target) && target.includes(uval);
    if (op === "gte") return typeof uval === "number" && uval >= target;
    if (op === "lte") return typeof uval === "number" && uval <= target;
    return false;
  }

  const result: Record<string, string> = {};
  for (const u of users) {
    const uid: string = u.user_id;
    if (!enabled) {
      result[uid] = offVar;
      continue;
    }
    if (Object.prototype.hasOwnProperty.call(allowlist, uid)) {
      result[uid] = allowlist[uid];
      continue;
    }
    const attrs: Record<string, any> = u.attributes || {};
    let assigned = defaultVar;
    for (const rule of rules) {
      const conds: Array<Record<string, any>> = rule.conditions || [];
      if (conds.every((c) => matchCond(attrs, c))) {
        assigned = rule.variation;
        break;
      }
    }
    result[uid] = assigned;
  }
  return result;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "allowlist_rules_and_missing_attr_neq_trap",
                            "args": [
                                {
                                    "enabled": True,
                                    "off_variation": "off",
                                    "allowlist": {"u1": "vip"},
                                    "rules": [
                                        {
                                            "conditions": [
                                                {"attr": "country", "op": "in", "value": ["US", "CA"]},
                                                {"attr": "age", "op": "gte", "value": 18},
                                            ],
                                            "variation": "v2",
                                        },
                                        {
                                            "conditions": [
                                                {"attr": "plan", "op": "neq", "value": "free"},
                                            ],
                                            "variation": "pro_beta",
                                        },
                                    ],
                                    "default_variation": "v1",
                                },
                                [
                                    {"user_id": "u1", "attributes": {"country": "JP"}},
                                    {"user_id": "u2", "attributes": {"country": "US", "age": 25, "plan": "pro"}},
                                    {"user_id": "u3", "attributes": {"country": "US"}},
                                    {"user_id": "u4", "attributes": {"plan": "team"}},
                                ],
                            ],
                            "expected": {
                                "u1": "vip",
                                "u2": "v2",
                                "u3": "v1",
                                "u4": "pro_beta",
                            },
                        },
                        {
                            "name": "kill_switch_overrides_allowlist_and_rules",
                            "args": [
                                {
                                    "enabled": False,
                                    "off_variation": "safe_off",
                                    "allowlist": {"u1": "vip"},
                                    "rules": [{"conditions": [], "variation": "v2"}],
                                    "default_variation": "v1",
                                },
                                [
                                    {"user_id": "u1", "attributes": {}},
                                    {"user_id": "u2", "attributes": {}},
                                ],
                            ],
                            "expected": {"u1": "safe_off", "u2": "safe_off"},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "lte_and_eq_boundaries_with_null_attr",
                            "args": [
                                {
                                    "enabled": True,
                                    "off_variation": "off",
                                    "allowlist": {},
                                    "rules": [
                                        {
                                            "conditions": [
                                                {"attr": "latency", "op": "lte", "value": 100},
                                                {"attr": "region", "op": "eq", "value": "eu"},
                                            ],
                                            "variation": "fast_eu",
                                        }
                                    ],
                                    "default_variation": "std",
                                },
                                [
                                    {"user_id": "a", "attributes": {"latency": 100, "region": "eu"}},
                                    {"user_id": "b", "attributes": {"latency": None, "region": "eu"}},
                                    {"user_id": "c", "attributes": {"latency": 101, "region": "eu"}},
                                ],
                            ],
                            "expected": {"a": "fast_eu", "b": "std", "c": "std"},
                        },
                        {
                            "name": "empty_users_list",
                            "args": [
                                {
                                    "enabled": True,
                                    "off_variation": "off",
                                    "allowlist": {},
                                    "rules": [],
                                    "default_variation": "v1",
                                },
                                [],
                            ],
                            "expected": {},
                        },
                    ],
                    "expected_complexity": {"time": "O(U * R * C)", "space": "O(U)"},
                    "hint_ladder": [
                        "Check `enabled == False` first, then `user_id in allowlist`, then iterate `rules` in order.",
                        "Extract a helper `match_cond(attrs, cond)` that immediately returns `False` if `attr` is absent or `None`/`null`.",
                        "Stop on the first rule where every condition passes; otherwise fall back to `default_variation`.",
                    ],
                    "hint_ladder_zh": [
                        "严格按照 `enabled` 熔断 -> `allowlist` 白名单 -> 顺序匹配 `rules` -> `default_variation` 兜底的流程评估。",
                        "编写 `match_cond` 辅助函数，属性不存在或为 `None`/`null` 时一律立即返回 `False`。",
                        "遇到第一条所有条件均满足的规则即停止并返回该规则变体。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Deterministic Percentage Rollout & Sticky Overrides",
                    "title_zh": "Part 2：确定性百分比灰度分桶与粘性覆盖",
                    "prompt_markdown_en": """### Background
To run consistent A/B tests and progressive rollouts across Python, Node.js, and TypeScript microservices without database lookups, every SDK must compute the exact same integer bucket `0..99` for a given user.

### Problem Statement
Write `assign_rollout_buckets(flag_key, salt, rollout_weights, sticky_overrides, user_ids)` (JS/TS: `assignRolloutBuckets(...)`):
- `flag_key`, `salt`: strings.
- `rollout_weights`: ordered list of `[variation_name, weight]` pairs where each `weight` is a non-negative integer and `sum(weights) <= 100`.
- `sticky_overrides`: dict `{user_id: variation_name}` that overrides deterministic hashing for listed users.
- `user_ids`: list of unique `user_id` strings.

Exact deterministic bucketing algorithm (must match across Python, JS, and TS):
1. If `user_id` is in `sticky_overrides`, assign `sticky_overrides[user_id]`.
2. Otherwise build string `s = f"{flag_key}:{salt}:{user_id}"` and compute:
   ```text
   h = 0
   for each character c in s:
       h = (h * 31 + code_point(c)) % 1000003
   bucket = h % 100   # integer in [0, 99]
   ```
   (where `code_point(c)` is `ord(c)` in Python and `s.charCodeAt(i)` in JS/TS).
3. Map `bucket` to cumulative half-open intervals across `rollout_weights`:
   - If `rollout_weights = [["v1", 20], ["v2", 30]]`:
     - `0 <= bucket < 20` -> `"v1"`
     - `20 <= bucket < 50` -> `"v2"`
     - `50 <= bucket < 100` -> `"control"` (unallocated remainder always falls back to `"control"`).
   - Entries with `weight == 0` cover an empty interval and are never selected.

Return:
```json
{
  "assignments": {"<user_id>": "<variation>"},
  "bucket_counts": {"<variation>": int}
}
```
`bucket_counts` maps each assigned variation (with count `> 0`) to the number of users assigned to it (including sticky overrides).

### Example
```text
flag_key = "checkout", salt = "s1", rollout_weights = [["v1", 10], ["v2", 70]], sticky_overrides = {"alice": "v1"}
Hash buckets for "checkout:s1:<user>":
- bob   -> 5  -> [0, 10)  -> "v1"
- carol -> 53 -> [10, 80) -> "v2"
- frank -> 85 -> >= 80    -> "control"
- alice -> sticky override -> "v1"
Output:
  assignments: {"alice": "v1", "bob": "v1", "carol": "v2", "frank": "control"}
  bucket_counts: {"v1": 2, "v2": 1, "control": 1}
```""",
                    "prompt_markdown_zh": """### 背景
为了让 Python / JS / TS 多语言微服务在无中心存储查询的情况下对同一用户分配完全一致的灰度变体，各端必须使用同一套确定性整数分桶公式。

### 题目要求
实现 `assign_rollout_buckets(flag_key, salt, rollout_weights, sticky_overrides, user_ids)`（JS/TS 为 `assignRolloutBuckets`）：
- 若 `user_id` 在 `sticky_overrides` 中，直接分配 `sticky_overrides[user_id]`。
- 否则构造字符串 `s = f"{flag_key}:{salt}:{user_id}"`，按以下公式计算 `0..99` 整数桶号：
  ```text
  h = 0
  for c in s:
      h = (h * 31 + code_point(c)) % 1000003
  bucket = h % 100
  ```
- 将 `rollout_weights`（如 `[["v1", 20], ["v2", 30]]`，权重总和 `<= 100`）映射为左闭右开累计区间 `[0, 20)`、`[20, 50)`；若 `bucket >= 权重总和`，则归入默认 `"control"`。
- 返回 `{"assignments": {user_id: variation}, "bucket_counts": {variation: count}}`（`bucket_counts` 仅统计计数 `> 0` 的变体，含粘性覆盖用户）。""",
                    "glossary_en": {
                        "bucketing salt": "A per-flag string mixed into the hash input so independent rollouts assign uncorrelated user cohorts.",
                        "sticky override": "A forced user-to-variation assignment bypassing percentage bucketing (e.g. QA testers or opted-in accounts).",
                    },
                    "glossary_zh": {
                        "分桶盐值 (Salt)": "混入哈希输入的开关专属字符串，使不同实验间的用户分桶相互独立无相关性。",
                        "粘性覆盖 (Sticky Override)": "绕过百分比哈希直接为特定用户固定分配指定变体的配置。",
                    },
                    "reading_traps": [
                        "Apply `% 1000003` at EVERY character step of the loop, then take `% 100` at the end",
                        "Intervals are half-open [cum, cum + weight): bucket == cum + weight moves to the next variation (or 'control')",
                        "Sticky overrides count toward bucket_counts too, and variations with 0 users are omitted from bucket_counts",
                    ],
                    "entry_function": {
                        "python": "assign_rollout_buckets",
                        "javascript": "assignRolloutBuckets",
                        "typescript": "assignRolloutBuckets",
                    },
                    "starter_code": {
                        "python": """def assign_rollout_buckets(
    flag_key: str,
    salt: str,
    rollout_weights: list[list],
    sticky_overrides: dict[str, str],
    user_ids: list[str],
) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function assignRolloutBuckets(flagKey, salt, rolloutWeights, stickyOverrides, userIds) {
  // Write your solution here
}
""",
                        "typescript": """function assignRolloutBuckets(
  flagKey: string,
  salt: string,
  rolloutWeights: Array<[string, number]>,
  stickyOverrides: Record<string, string>,
  userIds: string[]
): Record<string, any> {
  // Write your solution here
  return { assignments: {}, bucket_counts: {} };
}
""",
                    },
                    "reference_solution": {
                        "python": """def assign_rollout_buckets(
    flag_key: str,
    salt: str,
    rollout_weights: list[list],
    sticky_overrides: dict[str, str],
    user_ids: list[str],
) -> dict:
    def compute_bucket(uid: str) -> int:
        s = f"{flag_key}:{salt}:{uid}"
        h = 0
        for ch in s:
            h = (h * 31 + ord(ch)) % 1000003
        return h % 100

    assignments: dict[str, str] = {}
    bucket_counts: dict[str, int] = {}

    for uid in user_ids:
        if uid in sticky_overrides:
            chosen = sticky_overrides[uid]
        else:
            b = compute_bucket(uid)
            chosen = "control"
            cum = 0
            for var_name, weight in rollout_weights:
                if b < cum + weight:
                    chosen = var_name
                    break
                cum += weight
        assignments[uid] = chosen
        bucket_counts[chosen] = bucket_counts.get(chosen, 0) + 1

    return {"assignments": assignments, "bucket_counts": bucket_counts}
""",
                        "javascript": """function assignRolloutBuckets(flagKey, salt, rolloutWeights, stickyOverrides, userIds) {
  function computeBucket(uid) {
    const s = `${flagKey}:${salt}:${uid}`;
    let h = 0;
    for (let i = 0; i < s.length; i++) {
      h = (h * 31 + s.charCodeAt(i)) % 1000003;
    }
    return h % 100;
  }

  const assignments = {};
  const bucket_counts = {};

  for (const uid of userIds) {
    let chosen = "control";
    if (Object.prototype.hasOwnProperty.call(stickyOverrides, uid)) {
      chosen = stickyOverrides[uid];
    } else {
      const b = computeBucket(uid);
      let cum = 0;
      for (const [varName, weight] of rolloutWeights) {
        if (b < cum + weight) {
          chosen = varName;
          break;
        }
        cum += weight;
      }
    }
    assignments[uid] = chosen;
    bucket_counts[chosen] = (bucket_counts[chosen] || 0) + 1;
  }

  return { assignments, bucket_counts };
}
""",
                        "typescript": """function assignRolloutBuckets(
  flagKey: string,
  salt: string,
  rolloutWeights: Array<[string, number]>,
  stickyOverrides: Record<string, string>,
  userIds: string[]
): Record<string, any> {
  function computeBucket(uid: string): number {
    const s = `${flagKey}:${salt}:${uid}`;
    let h = 0;
    for (let i = 0; i < s.length; i++) {
      h = (h * 31 + s.charCodeAt(i)) % 1000003;
    }
    return h % 100;
  }

  const assignments: Record<string, string> = {};
  const bucket_counts: Record<string, number> = {};

  for (const uid of userIds) {
    let chosen = "control";
    if (Object.prototype.hasOwnProperty.call(stickyOverrides, uid)) {
      chosen = stickyOverrides[uid];
    } else {
      const b = computeBucket(uid);
      let cum = 0;
      for (const [varName, weight] of rolloutWeights) {
        if (b < cum + weight) {
          chosen = varName;
          break;
        }
        cum += weight;
      }
    }
    assignments[uid] = chosen;
    bucket_counts[chosen] = (bucket_counts[chosen] || 0) + 1;
  }

  return { assignments, bucket_counts };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "deterministic_buckets_with_sticky_and_control_fallback",
                            "args": [
                                "checkout",
                                "s1",
                                [["v1", 10], ["v2", 70]],
                                {"alice": "v1"},
                                ["alice", "bob", "carol", "frank"],
                            ],
                            "expected": {
                                "assignments": {"alice": "v1", "bob": "v1", "carol": "v2", "frank": "control"},
                                "bucket_counts": {"v1": 2, "v2": 1, "control": 1},
                            },
                        },
                        {
                            "name": "exact_interval_boundary_and_zero_weight",
                            "args": [
                                "checkout",
                                "s1",
                                [["a", 5], ["zero", 0], ["b", 48], ["c", 24]],
                                {},
                                ["bob", "eve", "carol", "dave"],
                            ],
                            "expected": {
                                "assignments": {"bob": "b", "eve": "b", "carol": "c", "dave": "control"},
                                "bucket_counts": {"b": 2, "c": 1, "control": 1},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "full_100_percent_rollout",
                            "args": [
                                "checkout",
                                "s1",
                                [["on", 100]],
                                {},
                                ["alice", "bob", "dave"],
                            ],
                            "expected": {
                                "assignments": {"alice": "on", "bob": "on", "dave": "on"},
                                "bucket_counts": {"on": 3},
                            },
                        },
                        {
                            "name": "zero_percent_rollout_all_control_except_override",
                            "args": [
                                "checkout",
                                "s1",
                                [],
                                {"eve": "canary"},
                                ["alice", "eve"],
                            ],
                            "expected": {
                                "assignments": {"alice": "control", "eve": "canary"},
                                "bucket_counts": {"control": 1, "canary": 1},
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(U * (L + W))", "space": "O(U)"},
                    "hint_ladder": [
                        "Implement the exact rolling hash loop `h = (h * 31 + code) % 1000003` over `flag_key + ':' + salt + ':' + uid` and return `h % 100`.",
                        "Walk cumulative weights with `if b < cum + weight: pick variation` so `weight == 0` is naturally skipped and half-open boundaries are exact.",
                        "Check `sticky_overrides` before hashing, and increment `bucket_counts[chosen]` for every user.",
                    ],
                    "hint_ladder_zh": [
                        "严格按照 `h = (h * 31 + code) % 1000003` 计算 `flag_key:salt:uid` 的哈希并取 `% 100`。",
                        "按累计权重判断 `b < cum + weight`，可自然兼容权重为 0 及左闭右开边界。",
                        "优先查 `sticky_overrides`，最后统一累加 `bucket_counts`。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Mutual-Exclusion Experiment Groups & Prerequisite Flag DAG",
                    "title_zh": "Part 3：实验互斥组与前置依赖 DAG 评估",
                    "prompt_markdown_en": """### Background
Large experimentation platforms support **mutual-exclusion (mutex) groups** so conflicting experiments never overlap on the same user, as well as **prerequisite flags** (e.g., `checkout_one_click` requires `new_checkout_ui == "on"`).

### Problem Statement
Write `evaluate_flag_dag(flags, mutex_groups, user_id)` (JS/TS: `evaluateFlagDag(flags, mutexGroups, userId)`) returning `{flag_key: final_variation}` for every key in `flags`.

Use the **exact same deterministic hash function** from Part 2:
```text
bucket(key_str) -> h = 0; for c in key_str: h = (h * 31 + code_point(c)) % 1000003; return h % 100
```

Inputs:
- `flags`: dict `{flag_key: {"enabled": bool, "prerequisites": [[req_flag, req_variation], ...], "salt": str, "rollout_weights": [[var, weight], ...], "off_variation": str}}`.
- `mutex_groups`: list of dicts `{"group_id": str, "salt": str, "slots": [[flag_key, weight], ...]}` (`sum(weight) <= 100`).
- `user_id`: string.

Evaluation rules:
1. **Mutual-exclusion layer**:
   - For each mutex group, compute `g_bucket = bucket(f"mutex:{group_id}:{salt}:{user_id}")`.
   - Find the single winning `flag_key` (if any) whose cumulative interval in `slots` contains `g_bucket`.
   - Every **other** `flag_key` listed in that group's `slots` is marked **excluded** for this user (if `g_bucket >= sum(weights)`, ALL flags in that group's `slots` are excluded!).
   - If a flag appears in multiple mutex groups, it is excluded if ANY group excludes it.
2. **DAG & Rollout evaluation** (with memoization + cycle detection):
   - A flag evaluates to its `off_variation` if ANY of the following holds:
     a. `flag["enabled"]` is `False`, OR
     b. `flag_key` was marked **excluded** by a mutex group, OR
     c. Any prerequisite `[req_flag, req_variation]` either does not exist in `flags`, is part of (or leads into) a **dependency cycle**, or evaluates to a value `!= req_variation`.
   - Otherwise, compute `f_bucket = bucket(f"{flag_key}:{flag['salt']}:{user_id}")` and select the variation from `flag["rollout_weights"]` whose cumulative half-open interval contains `f_bucket`; if `f_bucket >= sum(weights)`, return `flag["off_variation"]`.

### Example
```text
user_id = "alice"
mutex_groups = [{"group_id": "exp_grp", "salt": "m1", "slots": [["exp_a", 50], ["exp_b", 50]]}]
  -> bucket("mutex:exp_grp:m1:alice") == 69 -> "exp_b" wins, "exp_a" is EXCLUDED!
flags:
  "base_ui": enabled=True, prereqs=[], salt="s0", weights=[["on", 70]], off="off"         -> bucket=65 -> "on"
  "exp_a":   enabled=True, prereqs=[["base_ui","on"]], salt="sa", weights=[["v2", 50]], off="off" -> excluded -> "off"
  "exp_b":   enabled=True, prereqs=[["base_ui","on"]], salt="sb", weights=[["v1", 50]], off="off" -> bucket=10 -> "v1"
  "child_of_a": enabled=True, prereqs=[["exp_a","v2"]], salt="sc", weights=[["beta", 100]], off="off" -> prereq failed -> "off"
Output: {"base_ui": "on", "exp_a": "off", "exp_b": "v1", "child_of_a": "off"}
```""",
                    "prompt_markdown_zh": """### 背景
成熟实验平台同时支持**互斥实验组（Mutex Group）**（避免相互干扰的实验命中同一用户）以及**前置依赖开关（Prerequisite DAG）**（如某新功能要求基础开关处于 `"on"` 态）。

### 题目要求
实现 `evaluate_flag_dag(flags, mutex_groups, user_id)`（JS/TS 为 `evaluateFlagDag`），返回 `flags` 中每个开关的最终变体 `{flag_key: variation}`。沿用 Part 2 相同的确定性哈希函数 `bucket(key_str)`。

规则：
1. **互斥组过滤**：对每个互斥组计算 `bucket(f"mutex:{group_id}:{salt}:{user_id}")`，按 `slots` 累计权重至多选出 1 个获胜开关；该组 `slots` 中的其他全部开关均被标记为**排除（excluded）**（若落入未分配区间则全组均排除；若同一开关属于多个互斥组，任一组排除即排除）。
2. **依赖 DAG 与灰度求值**（带记忆化与环检测）：
   - 若开关 `enabled == False`、或被互斥组排除、或任一前置条件 `[req_flag, req_variation]` 不存在/陷入依赖环/最终求值不等于 `req_variation`，则该开关直接返回自身的 `off_variation`。
   - 否则计算 `bucket(f"{flag_key}:{salt}:{user_id}")` 并按 `rollout_weights` 匹配区间；未命中任何区间时返回 `off_variation`。""",
                    "glossary_en": {
                        "mutual-exclusion group": "A traffic layer partitioning users across conflicting experiments so each user enters at most one.",
                        "prerequisite DAG": "A directed acyclic graph of flag dependencies where child flags only activate if parent flags return required variations.",
                    },
                    "glossary_zh": {
                        "互斥实验组 (Mutex Group)": "正交分层架构中用于隔离冲突实验的流量层，确保单个用户最多命中组内一个实验。",
                        "前置依赖 DAG": "特性开关之间的有向依赖图，子开关仅在所有父开关均返回指定变体时才生效。",
                    },
                    "reading_traps": [
                        "Detect cycles during recursive evaluation (e.g. via a `visiting` set): cyclic nodes must safely return off_variation instead of recursing infinitely",
                        "Exclusion from a mutex group cascades to downstream flags that declare the excluded flag as a prerequisite",
                        "Fallback when flag rollout bucket >= sum(weights) is the flag's own off_variation (not hardcoded 'control')",
                    ],
                    "entry_function": {
                        "python": "evaluate_flag_dag",
                        "javascript": "evaluateFlagDag",
                        "typescript": "evaluateFlagDag",
                    },
                    "starter_code": {
                        "python": """def evaluate_flag_dag(
    flags: dict[str, dict],
    mutex_groups: list[dict],
    user_id: str,
) -> dict[str, str]:
    # Write your solution here
    pass
""",
                        "javascript": """function evaluateFlagDag(flags, mutexGroups, userId) {
  // Write your solution here
}
""",
                        "typescript": """function evaluateFlagDag(
  flags: Record<string, Record<string, any>>,
  mutexGroups: Array<Record<string, any>>,
  userId: string
): Record<string, string> {
  // Write your solution here
  return {};
}
""",
                    },
                    "reference_solution": {
                        "python": """def evaluate_flag_dag(
    flags: dict[str, dict],
    mutex_groups: list[dict],
    user_id: str,
) -> dict[str, str]:
    def bucket(key_str: str) -> int:
        h = 0
        for ch in key_str:
            h = (h * 31 + ord(ch)) % 1000003
        return h % 100

    excluded: set[str] = set()
    for grp in mutex_groups:
        gb = bucket(f"mutex:{grp['group_id']}:{grp['salt']}:{user_id}")
        winner = None
        cum = 0
        for fkey, weight in grp.get("slots", []):
            if winner is None and gb < cum + weight:
                winner = fkey
            cum += weight
        for fkey, _ in grp.get("slots", []):
            if fkey != winner:
                excluded.add(fkey)

    memo: dict[str, str] = {}
    visiting: set[str] = set()

    def eval_flag(fkey: str) -> str:
        if fkey in memo:
            return memo[fkey]
        cfg = flags[fkey]
        off_var = cfg["off_variation"]
        if fkey in visiting:
            return off_var
        if not cfg.get("enabled", False) or fkey in excluded:
            memo[fkey] = off_var
            return off_var

        visiting.add(fkey)
        prereqs_ok = True
        for req_flag, req_var in cfg.get("prerequisites", []):
            if req_flag not in flags or req_flag in visiting:
                prereqs_ok = False
                break
            if eval_flag(req_flag) != req_var:
                prereqs_ok = False
                break
        visiting.remove(fkey)

        if not prereqs_ok:
            memo[fkey] = off_var
            return off_var

        fb = bucket(f"{fkey}:{cfg['salt']}:{user_id}")
        chosen = off_var
        cum = 0
        for var_name, weight in cfg.get("rollout_weights", []):
            if fb < cum + weight:
                chosen = var_name
                break
            cum += weight
        memo[fkey] = chosen
        return chosen

    return {fkey: eval_flag(fkey) for fkey in flags}
""",
                        "javascript": """function evaluateFlagDag(flags, mutexGroups, userId) {
  function bucket(keyStr) {
    let h = 0;
    for (let i = 0; i < keyStr.length; i++) {
      h = (h * 31 + keyStr.charCodeAt(i)) % 1000003;
    }
    return h % 100;
  }

  const excluded = new Set();
  for (const grp of mutexGroups) {
    const gb = bucket(`mutex:${grp.group_id}:${grp.salt}:${userId}`);
    let winner = null;
    let cum = 0;
    const slots = grp.slots || [];
    for (const [fkey, weight] of slots) {
      if (winner === null && gb < cum + weight) {
        winner = fkey;
      }
      cum += weight;
    }
    for (const [fkey] of slots) {
      if (fkey !== winner) excluded.add(fkey);
    }
  }

  const memo = {};
  const visiting = new Set();

  function evalFlag(fkey) {
    if (Object.prototype.hasOwnProperty.call(memo, fkey)) return memo[fkey];
    const cfg = flags[fkey];
    const offVar = cfg.off_variation;
    if (visiting.has(fkey)) return offVar;
    if (!cfg.enabled || excluded.has(fkey)) {
      memo[fkey] = offVar;
      return offVar;
    }

    visiting.add(fkey);
    let prereqsOk = true;
    for (const [reqFlag, reqVar] of cfg.prerequisites || []) {
      if (!Object.prototype.hasOwnProperty.call(flags, reqFlag) || visiting.has(reqFlag)) {
        prereqsOk = false;
        break;
      }
      if (evalFlag(reqFlag) !== reqVar) {
        prereqsOk = false;
        break;
      }
    }
    visiting.delete(fkey);

    if (!prereqsOk) {
      memo[fkey] = offVar;
      return offVar;
    }

    const fb = bucket(`${fkey}:${cfg.salt}:${userId}`);
    let chosen = offVar;
    let cum = 0;
    for (const [varName, weight] of cfg.rollout_weights || []) {
      if (fb < cum + weight) {
        chosen = varName;
        break;
      }
      cum += weight;
    }
    memo[fkey] = chosen;
    return chosen;
  }

  const res = {};
  for (const fkey of Object.keys(flags)) {
    res[fkey] = evalFlag(fkey);
  }
  return res;
}
""",
                        "typescript": """function evaluateFlagDag(
  flags: Record<string, Record<string, any>>,
  mutexGroups: Array<Record<string, any>>,
  userId: string
): Record<string, string> {
  function bucket(keyStr: string): number {
    let h = 0;
    for (let i = 0; i < keyStr.length; i++) {
      h = (h * 31 + keyStr.charCodeAt(i)) % 1000003;
    }
    return h % 100;
  }

  const excluded = new Set<string>();
  for (const grp of mutexGroups) {
    const gb = bucket(`mutex:${grp.group_id}:${grp.salt}:${userId}`);
    let winner: string | null = null;
    let cum = 0;
    const slots: Array<[string, number]> = grp.slots || [];
    for (const [fkey, weight] of slots) {
      if (winner === null && gb < cum + weight) {
        winner = fkey;
      }
      cum += weight;
    }
    for (const [fkey] of slots) {
      if (fkey !== winner) excluded.add(fkey);
    }
  }

  const memo: Record<string, string> = {};
  const visiting = new Set<string>();

  function evalFlag(fkey: string): string {
    if (Object.prototype.hasOwnProperty.call(memo, fkey)) return memo[fkey];
    const cfg = flags[fkey];
    const offVar: string = cfg.off_variation;
    if (visiting.has(fkey)) return offVar;
    if (!cfg.enabled || excluded.has(fkey)) {
      memo[fkey] = offVar;
      return offVar;
    }

    visiting.add(fkey);
    let prereqsOk = true;
    const prereqs: Array<[string, string]> = cfg.prerequisites || [];
    for (const [reqFlag, reqVar] of prereqs) {
      if (!Object.prototype.hasOwnProperty.call(flags, reqFlag) || visiting.has(reqFlag)) {
        prereqsOk = false;
        break;
      }
      if (evalFlag(reqFlag) !== reqVar) {
        prereqsOk = false;
        break;
      }
    }
    visiting.delete(fkey);

    if (!prereqsOk) {
      memo[fkey] = offVar;
      return offVar;
    }

    const fb = bucket(`${fkey}:${cfg.salt}:${userId}`);
    let chosen = offVar;
    let cum = 0;
    const weights: Array<[string, number]> = cfg.rollout_weights || [];
    for (const [varName, weight] of weights) {
      if (fb < cum + weight) {
        chosen = varName;
        break;
      }
      cum += weight;
    }
    memo[fkey] = chosen;
    return chosen;
  }

  const res: Record<string, string> = {};
  for (const fkey of Object.keys(flags)) {
    res[fkey] = evalFlag(fkey);
  }
  return res;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "mutex_exclusion_cascades_to_prerequisite_child",
                            "args": [
                                {
                                    "base_ui": {"enabled": True, "prerequisites": [], "salt": "s0", "rollout_weights": [["on", 70]], "off_variation": "off"},
                                    "exp_a": {"enabled": True, "prerequisites": [["base_ui", "on"]], "salt": "sa", "rollout_weights": [["v2", 50]], "off_variation": "off"},
                                    "exp_b": {"enabled": True, "prerequisites": [["base_ui", "on"]], "salt": "sb", "rollout_weights": [["v1", 50]], "off_variation": "off"},
                                    "child_of_a": {"enabled": True, "prerequisites": [["exp_a", "v2"]], "salt": "sc", "rollout_weights": [["beta", 100]], "off_variation": "off"},
                                },
                                [{"group_id": "exp_grp", "salt": "m1", "slots": [["exp_a", 50], ["exp_b", 50]]}],
                                "alice",
                            ],
                            "expected": {
                                "base_ui": "on",
                                "exp_a": "off",
                                "exp_b": "v1",
                                "child_of_a": "off",
                            },
                        },
                        {
                            "name": "winning_mutex_enables_prereq_chain",
                            "args": [
                                {
                                    "base_ui": {"enabled": True, "prerequisites": [], "salt": "s0", "rollout_weights": [["on", 70]], "off_variation": "off"},
                                    "exp_a": {"enabled": True, "prerequisites": [["base_ui", "on"]], "salt": "sa", "rollout_weights": [["v2", 50]], "off_variation": "off"},
                                    "exp_b": {"enabled": True, "prerequisites": [["base_ui", "on"]], "salt": "sb", "rollout_weights": [["v1", 100]], "off_variation": "off"},
                                    "child_of_a": {"enabled": True, "prerequisites": [["exp_a", "v2"]], "salt": "sc", "rollout_weights": [["beta", 50]], "off_variation": "off"},
                                },
                                [{"group_id": "exp_grp", "salt": "m1", "slots": [["exp_a", 50], ["exp_b", 50]]}],
                                "carol",
                            ],
                            "expected": {
                                "base_ui": "on",
                                "exp_a": "v2",
                                "exp_b": "off",
                                "child_of_a": "beta",
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "cycle_and_missing_prerequisite_return_off_safely",
                            "args": [
                                {
                                    "cyc1": {"enabled": True, "prerequisites": [["cyc2", "on"]], "salt": "s1", "rollout_weights": [["on", 100]], "off_variation": "off1"},
                                    "cyc2": {"enabled": True, "prerequisites": [["cyc1", "on"]], "salt": "s2", "rollout_weights": [["on", 100]], "off_variation": "off2"},
                                    "orphan": {"enabled": True, "prerequisites": [["missing_flag", "on"]], "salt": "s3", "rollout_weights": [["on", 100]], "off_variation": "off3"},
                                },
                                [],
                                "dave",
                            ],
                            "expected": {
                                "cyc1": "off1",
                                "cyc2": "off2",
                                "orphan": "off3",
                            },
                        },
                        {
                            "name": "unallocated_mutex_slot_excludes_all_group_flags",
                            "args": [
                                {
                                    "exp_a": {"enabled": True, "prerequisites": [], "salt": "sa", "rollout_weights": [["v2", 100]], "off_variation": "off_a"},
                                    "exp_b": {"enabled": True, "prerequisites": [], "salt": "sb", "rollout_weights": [["v1", 100]], "off_variation": "off_b"},
                                },
                                [{"group_id": "exp_grp", "salt": "m1", "slots": [["exp_a", 30], ["exp_b", 30]]}],
                                "alice",
                            ],
                            "expected": {
                                "exp_a": "off_a",
                                "exp_b": "off_b",
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(G * S + F + E)", "space": "O(F)"},
                    "hint_ladder": [
                        "Resolve all `mutex_groups` first into an `excluded` set of `flag_key`s before evaluating individual flags.",
                        "Use recursive DFS with a `memo` cache and a `visiting` stack set to evaluate prerequisite chains and break cycles cleanly.",
                        "If any prerequisite is missing, currently in `visiting`, or evaluates to the wrong variation, memoize and return `off_variation`.",
                    ],
                    "hint_ladder_zh": [
                        "先遍历所有 `mutex_groups` 计算出被排除的开关集合 `excluded`。",
                        "使用带 `memo` 缓存和 `visiting` 栈集合的 DFS 递归求值前置依赖，遇到环时安全返回 `off_variation`。",
                        "所有前置条件满足后再计算当前开关的灰度桶号，落空时回退到该开关自身的 `off_variation`。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # BACKEND EXTRA 5 (Senior): Flash-Sale Inventory Reservation & Expiry Coordinator
    # =========================================================================
    {
        "slug": "backend-inventory-lock-senior",
        "title": "Flash-Sale Inventory Reservation & Expiry Coordinator",
        "domain": "backend",
        "level": "senior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Flash-Sale Inventory Reservation & Expiry Coordinator",
            "title_zh": "秒杀库存预占、超时释放与超卖防护引擎",
            "domain": "backend",
            "level": "senior",
            "template_type": "standard_60",
            "summary_en": "Engineer an atomic multi-SKU inventory reservation coordinator with TTL lease reclamation, per-user purchase caps, and FIFO waitlist auto-fulfillment under flash-sale contention.",
            "summary_zh": "实现防超卖的多 SKU 原子库存预占系统、基于 TTL 租约的超时库存回收机制，以及高并发秒杀场景下的单人限购与 FIFO 候补队列自动递补引擎。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Pessimistic vs Optimistic Locking & Redis Lua Atomic Deduction",
                    "topic_zh": "悲观锁、乐观锁与 Redis Lua 原子库存扣减",
                    "prompt_en": "During a 100,000 QPS flash sale for 500 limited-edition GPUs, compare `SELECT ... FOR UPDATE` (pessimistic lock), `UPDATE inventory SET qty = qty - 1 WHERE sku = ? AND qty >= 1` (optimistic/conditional update), and Redis Lua scripts for preventing oversells. Where does each approach bottleneck, and how do you handle multi-SKU bundles without deadlocks?",
                    "prompt_zh": "面对 10 万 QPS 抢购 500 张限量显卡的秒杀场景，对比数据库悲观锁（`SELECT ... FOR UPDATE`）、条件更新/乐观锁以及 Redis Lua 原子扣减在防超卖与吞吐量上的表现。当订单包含多个 SKU 组合扣减时，如何避免死锁？",
                    "key_points": [
                        "DB row locks (`SELECT FOR UPDATE`) serialize all contenders on a single hot row and saturate connection pools quickly",
                        "Conditional atomic SQL (`WHERE qty >= :n`) avoids holding locks across app logic, while Redis Lua runs single-threaded in-memory at ~100k ops/s with atomic check-and-decrement + per-user quota checks",
                        "For multi-SKU atomic reservations, acquire locks in a canonical sorted SKU order (or shard/bucket hot SKU inventory) to prevent circular deadlocks",
                        "Async write-behind from Redis to durable DB requires idempotent order creation tokens and Redis persistence/reconciliation safeguards",
                    ],
                    "follow_ups": [
                        "If Redis crashes and fails over to an asynchronous replica right after confirming a reservation, how could an oversell occur and how do you reconcile it?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Reservation Lease Expiry, Payment Race Conditions & Waitlist Fairness",
                    "topic_zh": "库存租约超时回收、支付临界态竞态与候补公平性",
                    "prompt_en": "Suppose a customer holds a 10-minute checkout reservation, and their payment webhook arrives at 10m01s—one second after your expiry sweeper reclaimed the stock and promoted a waitlisted buyer. How do you design the state machine and lease fencing to handle late payments cleanly without double-allocating inventory?",
                    "prompt_zh": "用户预占库存 10 分钟，但在第 10 分 01 秒才收到支付成功回调，而 1 秒前超时回收任务已释放库存并自动递补给候补买家。请设计状态机、租约校验与资金退款/补偿方案来优雅处理这一临界竞态。",
                    "key_points": [
                        "Make reservation state transitions strictly atomic via CAS (`WHERE res_id = ? AND status = 'HELD' AND expires_at > NOW()`) so confirm and expire are mutually exclusive",
                        "Add a grace buffer between client-displayed countdown (e.g., 9m30s) and hard backend reclamation (10m00s) to minimize payment-at-boundary races",
                        "If a payment succeeds after the reservation already transitioned to `EXPIRED`, attempt re-reservation if stock remains; otherwise trigger an automatic idempotent refund and notify the user",
                        "Use a durable delayed queue or Redis ZSET scored by `expires_at` rather than relying solely on unreliable Redis keyspace expiration notifications",
                    ],
                    "follow_ups": [
                        "Why are Redis keyspace `__keyevent@0__:expired` notifications unsafe as the sole trigger for returning reserved stock?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Atomic Multi-SKU Reservation & Confirmation",
                    "title_zh": "Part 1：多 SKU 原子库存预占、确认与取消",
                    "prompt_markdown_en": """### Background
A checkout cart can contain multiple SKUs (e.g., 1 laptop + 2 cables). Inventory reservations must be strictly **all-or-nothing** so a partial stock failure never leaks held units.

### Problem Statement
Write `process_reservations(initial_stock, ops)` (JS/TS: `processReservations(initialStock, ops)`):
- `initial_stock`: dict `{sku: available_qty}` (non-negative integers).
- `ops`: ordered list of operation dicts:
  1. `{"op": "RESERVE", "res_id": str, "items": {sku: qty}}`:
     - Succeeds iff: `res_id` has **not** already been created by an earlier successful `RESERVE`, `items` is non-empty, every `qty > 0`, and for **every** `(sku, qty)` in `items`, `available.get(sku, 0) >= qty`.
     - If valid: atomically subtract all requested quantities, record `res_id` in state `"HELD"`, and append `{"res_id": res_id, "status": "HELD"}`.
     - Otherwise: deduct **nothing** and append `{"res_id": res_id, "status": "REJECTED"}`.
  2. `{"op": "CONFIRM", "res_id": str}`:
     - If `res_id` is currently `"HELD"`: transition it to `"CONFIRMED"` (stock stays permanently consumed) and append `{"res_id": res_id, "status": "CONFIRMED"}`.
     - Else (unknown, already `"CONFIRMED"`, or `"CANCELLED"`): append `{"res_id": res_id, "status": "FAILED"}`.
  3. `{"op": "CANCEL", "res_id": str}`:
     - If `res_id` is currently `"HELD"`: transition it to `"CANCELLED"`, restore all its reserved quantities back to `available`, and append `{"res_id": res_id, "status": "CANCELLED"}`.
     - Else (cannot cancel `"CONFIRMED"`, unknown, or already `"CANCELLED"`): append `{"res_id": res_id, "status": "FAILED"}`.

Return:
```json
{
  "events": [{"res_id": "...", "status": "..."}, ...],
  "remaining_stock": {"<sku>": int}
}
```
Do not mutate the input `initial_stock` dict.

### Example
```text
initial_stock = {"gpu": 2, "psu": 1}
ops = [
  {"op": "RESERVE", "res_id": "r1", "items": {"gpu": 1, "psu": 2}},  # REJECTED (only 1 psu; gpu untouched!)
  {"op": "RESERVE", "res_id": "r2", "items": {"gpu": 2, "psu": 1}},  # HELD (gpu=0, psu=0)
  {"op": "CANCEL",  "res_id": "r2"},                                 # CANCELLED (gpu=2, psu=1)
  {"op": "CONFIRM", "res_id": "r2"}                                  # FAILED (already cancelled)
]
Output:
  events: [{"res_id":"r1","status":"REJECTED"}, {"res_id":"r2","status":"HELD"}, {"res_id":"r2","status":"CANCELLED"}, {"res_id":"r2","status":"FAILED"}]
  remaining_stock: {"gpu": 2, "psu": 1}
```""",
                    "prompt_markdown_zh": """### 背景
电商购物车通常包含多个商品 SKU，下单预占库存必须保证**全有或全无的原子性**：任意一个 SKU 库存不足时，整笔预占回滚，不能扣减其他 SKU。

### 题目要求
实现 `process_reservations(initial_stock, ops)`（JS/TS 为 `processReservations`）：
- `initial_stock`：`{sku: available_qty}` 初始可用库存字典。
- `ops` 操作序列：
  1. `RESERVE`（`res_id`, `items: {sku: qty}`）：仅当 `res_id` 尚未成功创建过、`items` 非空、所有 `qty > 0` 且所有 SKU 库存均充足（`available.get(sku, 0) >= qty`）时，一次性扣除全部数量并置为 `"HELD"`；否则不扣任何库存并输出 `"REJECTED"`。
  2. `CONFIRM`（`res_id`）：仅当处于 `"HELD"` 态时转为 `"CONFIRMED"`（库存永久扣减）；否则输出 `"FAILED"`。
  3. `CANCEL`（`res_id`）：仅当处于 `"HELD"` 态时转为 `"CANCELLED"` 并归还全部预占库存；否则（含已 `"CONFIRMED"`）输出 `"FAILED"`。

返回 `{"events": [{"res_id": ..., "status": ...}, ...], "remaining_stock": {sku: int}}`（不得修改原输入字典）。""",
                    "glossary_en": {
                        "atomic reservation": "An all-or-nothing inventory hold across multiple SKUs so partial failures never leak stock.",
                        "SKU (Stock Keeping Unit)": "Unique identifier representing a distinct sellable product variant.",
                    },
                    "glossary_zh": {
                        "原子库存预占": "跨多个 SKU 的全有或全无锁定操作，失败时零残留扣减。",
                        "SKU（最小存货单位）": "唯一标识某一款可售商品规格的编号。",
                    },
                    "reading_traps": [
                        "Validate ALL SKUs in a RESERVE before decrementing ANY SKU (avoid partial deduction bug)",
                        "Cannot CANCEL a reservation that has already been CONFIRMED, and cannot CONFIRM twice",
                        "Reject unknown SKUs, empty items dicts, or non-positive quantities (qty <= 0)",
                    ],
                    "entry_function": {
                        "python": "process_reservations",
                        "javascript": "processReservations",
                        "typescript": "processReservations",
                    },
                    "starter_code": {
                        "python": """def process_reservations(initial_stock: dict[str, int], ops: list[dict]) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function processReservations(initialStock, ops) {
  // Write your solution here
}
""",
                        "typescript": """function processReservations(
  initialStock: Record<string, number>,
  ops: Array<Record<string, any>>
): Record<string, any> {
  // Write your solution here
  return { events: [], remaining_stock: {} };
}
""",
                    },
                    "reference_solution": {
                        "python": """def process_reservations(initial_stock: dict[str, int], ops: list[dict]) -> dict:
    stock = dict(initial_stock)
    reservations: dict[str, dict] = {}
    events: list[dict] = []

    for op in ops:
        kind = op["op"]
        rid = op["res_id"]
        if kind == "RESERVE":
            items = op.get("items") or {}
            can_hold = (
                rid not in reservations
                and len(items) > 0
                and all(qty > 0 and stock.get(sku, 0) >= qty for sku, qty in items.items())
            )
            if can_hold:
                for sku, qty in items.items():
                    stock[sku] -= qty
                reservations[rid] = {"status": "HELD", "items": dict(items)}
                events.append({"res_id": rid, "status": "HELD"})
            else:
                events.append({"res_id": rid, "status": "REJECTED"})
        elif kind == "CONFIRM":
            rec = reservations.get(rid)
            if rec and rec["status"] == "HELD":
                rec["status"] = "CONFIRMED"
                events.append({"res_id": rid, "status": "CONFIRMED"})
            else:
                events.append({"res_id": rid, "status": "FAILED"})
        elif kind == "CANCEL":
            rec = reservations.get(rid)
            if rec and rec["status"] == "HELD":
                rec["status"] = "CANCELLED"
                for sku, qty in rec["items"].items():
                    stock[sku] += qty
                events.append({"res_id": rid, "status": "CANCELLED"})
            else:
                events.append({"res_id": rid, "status": "FAILED"})

    return {"events": events, "remaining_stock": stock}
""",
                        "javascript": """function processReservations(initialStock, ops) {
  const stock = { ...initialStock };
  const reservations = new Map();
  const events = [];

  for (const op of ops) {
    const kind = op.op;
    const rid = op.res_id;
    if (kind === "RESERVE") {
      const items = op.items || {};
      const entries = Object.entries(items);
      let canHold = !reservations.has(rid) && entries.length > 0;
      if (canHold) {
        for (const [sku, qty] of entries) {
          const avail = Object.prototype.hasOwnProperty.call(stock, sku) ? stock[sku] : 0;
          if (qty <= 0 || avail < qty) {
            canHold = false;
            break;
          }
        }
      }
      if (canHold) {
        for (const [sku, qty] of entries) {
          stock[sku] -= qty;
        }
        reservations.set(rid, { status: "HELD", items: { ...items } });
        events.push({ res_id: rid, status: "HELD" });
      } else {
        events.push({ res_id: rid, status: "REJECTED" });
      }
    } else if (kind === "CONFIRM") {
      const rec = reservations.get(rid);
      if (rec && rec.status === "HELD") {
        rec.status = "CONFIRMED";
        events.push({ res_id: rid, status: "CONFIRMED" });
      } else {
        events.push({ res_id: rid, status: "FAILED" });
      }
    } else if (kind === "CANCEL") {
      const rec = reservations.get(rid);
      if (rec && rec.status === "HELD") {
        rec.status = "CANCELLED";
        for (const [sku, qty] of Object.entries(rec.items)) {
          stock[sku] += qty;
        }
        events.push({ res_id: rid, status: "CANCELLED" });
      } else {
        events.push({ res_id: rid, status: "FAILED" });
      }
    }
  }
  return { events, remaining_stock: stock };
}
""",
                        "typescript": """function processReservations(
  initialStock: Record<string, number>,
  ops: Array<Record<string, any>>
): Record<string, any> {
  const stock: Record<string, number> = { ...initialStock };
  const reservations = new Map<string, { status: string; items: Record<string, number> }>();
  const events: Array<{ res_id: string; status: string }> = [];

  for (const op of ops) {
    const kind: string = op.op;
    const rid: string = op.res_id;
    if (kind === "RESERVE") {
      const items: Record<string, number> = op.items || {};
      const entries = Object.entries(items);
      let canHold = !reservations.has(rid) && entries.length > 0;
      if (canHold) {
        for (const [sku, qty] of entries) {
          const avail = Object.prototype.hasOwnProperty.call(stock, sku) ? stock[sku] : 0;
          if (qty <= 0 || avail < qty) {
            canHold = false;
            break;
          }
        }
      }
      if (canHold) {
        for (const [sku, qty] of entries) {
          stock[sku] -= qty;
        }
        reservations.set(rid, { status: "HELD", items: { ...items } });
        events.push({ res_id: rid, status: "HELD" });
      } else {
        events.push({ res_id: rid, status: "REJECTED" });
      }
    } else if (kind === "CONFIRM") {
      const rec = reservations.get(rid);
      if (rec && rec.status === "HELD") {
        rec.status = "CONFIRMED";
        events.push({ res_id: rid, status: "CONFIRMED" });
      } else {
        events.push({ res_id: rid, status: "FAILED" });
      }
    } else if (kind === "CANCEL") {
      const rec = reservations.get(rid);
      if (rec && rec.status === "HELD") {
        rec.status = "CANCELLED";
        for (const [sku, qty] of Object.entries(rec.items)) {
          stock[sku] += qty;
        }
        events.push({ res_id: rid, status: "CANCELLED" });
      } else {
        events.push({ res_id: rid, status: "FAILED" });
      }
    }
  }
  return { events, remaining_stock: stock };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "atomic_rollback_and_cancel_restores_stock",
                            "args": [
                                {"gpu": 2, "psu": 1},
                                [
                                    {"op": "RESERVE", "res_id": "r1", "items": {"gpu": 1, "psu": 2}},
                                    {"op": "RESERVE", "res_id": "r2", "items": {"gpu": 2, "psu": 1}},
                                    {"op": "CANCEL", "res_id": "r2"},
                                    {"op": "CONFIRM", "res_id": "r2"},
                                ],
                            ],
                            "expected": {
                                "events": [
                                    {"res_id": "r1", "status": "REJECTED"},
                                    {"res_id": "r2", "status": "HELD"},
                                    {"res_id": "r2", "status": "CANCELLED"},
                                    {"res_id": "r2", "status": "FAILED"},
                                ],
                                "remaining_stock": {"gpu": 2, "psu": 1},
                            },
                        },
                        {
                            "name": "confirmed_order_cannot_be_cancelled_or_double_confirmed",
                            "args": [
                                {"phone": 3},
                                [
                                    {"op": "RESERVE", "res_id": "r1", "items": {"phone": 2}},
                                    {"op": "CONFIRM", "res_id": "r1"},
                                    {"op": "CANCEL", "res_id": "r1"},
                                    {"op": "CONFIRM", "res_id": "r1"},
                                    {"op": "RESERVE", "res_id": "r2", "items": {"phone": 1}},
                                ],
                            ],
                            "expected": {
                                "events": [
                                    {"res_id": "r1", "status": "HELD"},
                                    {"res_id": "r1", "status": "CONFIRMED"},
                                    {"res_id": "r1", "status": "FAILED"},
                                    {"res_id": "r1", "status": "FAILED"},
                                    {"res_id": "r2", "status": "HELD"},
                                ],
                                "remaining_stock": {"phone": 0},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "duplicate_res_id_and_invalid_items_rejected",
                            "args": [
                                {"a": 5},
                                [
                                    {"op": "RESERVE", "res_id": "r1", "items": {"a": 2}},
                                    {"op": "RESERVE", "res_id": "r1", "items": {"a": 1}},
                                    {"op": "RESERVE", "res_id": "r2", "items": {"a": 0}},
                                    {"op": "RESERVE", "res_id": "r3", "items": {"unknown": 1}},
                                    {"op": "RESERVE", "res_id": "r4", "items": {}},
                                ],
                            ],
                            "expected": {
                                "events": [
                                    {"res_id": "r1", "status": "HELD"},
                                    {"res_id": "r1", "status": "REJECTED"},
                                    {"res_id": "r2", "status": "REJECTED"},
                                    {"res_id": "r3", "status": "REJECTED"},
                                    {"res_id": "r4", "status": "REJECTED"},
                                ],
                                "remaining_stock": {"a": 3},
                            },
                        },
                        {
                            "name": "unknown_confirm_and_cancel_fail",
                            "args": [
                                {"x": 1},
                                [
                                    {"op": "CONFIRM", "res_id": "ghost"},
                                    {"op": "CANCEL", "res_id": "ghost"},
                                ],
                            ],
                            "expected": {
                                "events": [
                                    {"res_id": "ghost", "status": "FAILED"},
                                    {"res_id": "ghost", "status": "FAILED"},
                                ],
                                "remaining_stock": {"x": 1},
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(sum(len(items)))", "space": "O(R + S)"},
                    "hint_ladder": [
                        "Copy `initial_stock` first so the caller's dict is never mutated.",
                        "Perform a two-pass check on `RESERVE`: verify every SKU has sufficient stock before deducting any SKU.",
                        "Store `{status, items}` per `res_id` so `CANCEL` knows the exact quantities to return.",
                    ],
                    "hint_ladder_zh": [
                        "先拷贝 `initial_stock` 避免修改输入字典。",
                        "`RESERVE` 分两步：先确认所有 SKU 数量合法且库存足够，全部通过后再统一扣减。",
                        "记录每笔预占的 `{status, items}`，取消时仅当状态为 `HELD` 才回补库存。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: TTL Lease Reclamation & Reservation Extension",
                    "title_zh": "Part 2：基于 TTL 租约的超时回收与续期",
                    "prompt_markdown_en": """### Background
Shoppers frequently abandon checkout carts. Without reservation expiration, abandoned holds lock up limited inventory forever.

### Problem Statement
Write `process_ttl_reservations(initial_stock, default_ttl, ops)` (JS/TS: `processTtlReservations(initialStock, defaultTtl, ops)`):
- Every op in `ops` includes an integer `"ts"` (non-decreasing chronological order).
- **Mandatory expiry sweep BEFORE every op**:
  - At the op's timestamp `ts`, find all currently `"HELD"` reservations with `expires_at <= ts`.
  - Transition each to `"EXPIRED"`, restore all its reserved quantities back to `available`, and record its `res_id` in `expired_ids`.
  - (Do **not** run any extra sweep after the final op — state reflects the final op's timestamp.)
- Operations:
  1. `{"op": "RESERVE", "res_id": str, "items": {sku: qty}, "ts": int}` (optional `"ttl": int`; if omitted or `None`, use `default_ttl`):
     - If `ttl <= 0`, reject (`"REJECTED"`).
     - Otherwise perform Part 1's atomic multi-SKU check-and-hold; on success set `expires_at = ts + ttl`, status `"HELD"`; else `"REJECTED"`.
  2. `{"op": "EXTEND", "res_id": str, "extra_ttl": int, "ts": int}`:
     - (After expiry sweep at `ts`!) If `res_id` is still `"HELD"` and `extra_ttl > 0`, update `expires_at += extra_ttl` and emit `{"res_id": res_id, "status": "EXTENDED"}`; else emit `{"res_id": res_id, "status": "FAILED"}`.
  3. `{"op": "CONFIRM", "res_id": str, "ts": int}`:
     - (After expiry sweep at `ts`!) If still `"HELD"`, mark `"CONFIRMED"` (never expires once confirmed!) and emit `"CONFIRMED"`; else `"FAILED"`.
  4. `{"op": "CANCEL", "res_id": str, "ts": int}`:
     - (After expiry sweep at `ts`!) If still `"HELD"`, restore stock, mark `"CANCELLED"`, emit `"CANCELLED"`; else `"FAILED"`.

Return:
```json
{
  "events": [{"res_id": "...", "status": "..."}, ...],
  "expired_ids": ["<sorted unique expired res_ids>"],
  "remaining_stock": {"<sku>": int}
}
```

### Example
```text
initial_stock = {"gpu": 1}, default_ttl = 10
ops = [
  {"op": "RESERVE", "res_id": "r1", "items": {"gpu": 1}, "ts": 0},   # HELD, expires_at=10
  {"op": "RESERVE", "res_id": "r2", "items": {"gpu": 1}, "ts": 10},  # sweep expires r1 first! -> r2 HELD (expires_at=20)
  {"op": "CONFIRM", "res_id": "r1", "ts": 11},                       # FAILED (r1 already expired)
  {"op": "EXTEND",  "res_id": "r2", "extra_ttl": 5, "ts": 19},       # EXTENDED -> expires_at=25
  {"op": "CONFIRM", "res_id": "r2", "ts": 24}                        # CONFIRMED
]
Output:
  events: [r1:HELD, r2:HELD, r1:FAILED, r2:EXTENDED, r2:CONFIRMED]
  expired_ids: ["r1"]
  remaining_stock: {"gpu": 0}
```""",
                    "prompt_markdown_zh": """### 背景
用户经常在支付前放弃下单，若预占库存没有租约过期机制，限量商品将被长期锁死。

### 题目要求
实现 `process_ttl_reservations(initial_stock, default_ttl, ops)`（JS/TS 为 `processTtlReservations`）：
- `ops` 按时间戳 `ts` 非递减排列。
- **执行每条操作前必须先清理过期预占**：将所有当前 `"HELD"` 且 `expires_at <= ts` 的预占标记为 `"EXPIRED"`、归还库存并记入 `expired_ids`（最后一条操作结束后不再额外扫描）。
- 支持操作：
  1. `RESERVE`（含可选 `ttl`，缺失或 `None` 时用 `default_ttl`；若 `ttl <= 0` 直接 `"REJECTED"`）：通过 Part 1 原子校验后记 `expires_at = ts + ttl`，状态 `"HELD"`。
  2. `EXTEND`（`res_id`, `extra_ttl`, `ts`）：清理后若仍为 `"HELD"` 且 `extra_ttl > 0`，则 `expires_at += extra_ttl`，输出 `"EXTENDED"`；否则 `"FAILED"`。
  3. `CONFIRM` / `CANCEL`：清理后仅对仍处于 `"HELD"` 的预占生效（已确认订单永不过期）。

返回 `{"events": [...], "expired_ids": 排序后的过期 res_id 列表, "remaining_stock": {...}}`。""",
                    "glossary_en": {
                        "lease reclamation": "Releasing held resources back to the available pool once their reservation TTL elapses.",
                        "lease extension": "Pushing forward `expires_at` for an active unexpired reservation (e.g., while waiting on 3DS payment verification).",
                    },
                    "glossary_zh": {
                        "租约回收 (Lease Reclamation)": "预占到期后自动失效并把锁定的库存归还给可用库存池。",
                        "租约续期 (Lease Extension)": "对尚未过期的活跃预占延长 `expires_at`（如支付网关二次验证期间）。",
                    },
                    "reading_traps": [
                        "Expiry boundary is expires_at <= ts: a hold created at ts=0 with ttl=10 is EXPIRED at ts=10 BEFORE any op at ts=10 runs",
                        "EXTEND adds extra_ttl to the existing expires_at (not ts + extra_ttl)",
                        "CONFIRMED reservations must never expire on subsequent sweeps",
                    ],
                    "entry_function": {
                        "python": "process_ttl_reservations",
                        "javascript": "processTtlReservations",
                        "typescript": "processTtlReservations",
                    },
                    "starter_code": {
                        "python": """def process_ttl_reservations(
    initial_stock: dict[str, int], default_ttl: int, ops: list[dict]
) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function processTtlReservations(initialStock, defaultTtl, ops) {
  // Write your solution here
}
""",
                        "typescript": """function processTtlReservations(
  initialStock: Record<string, number>,
  defaultTtl: number,
  ops: Array<Record<string, any>>
): Record<string, any> {
  // Write your solution here
  return { events: [], expired_ids: [], remaining_stock: {} };
}
""",
                    },
                    "reference_solution": {
                        "python": """def process_ttl_reservations(
    initial_stock: dict[str, int], default_ttl: int, ops: list[dict]
) -> dict:
    stock = dict(initial_stock)
    reservations: dict[str, dict] = {}
    events: list[dict] = []
    expired_ids: list[str] = []

    def sweep(now: int) -> None:
        for rid, rec in reservations.items():
            if rec["status"] == "HELD" and rec["expires_at"] <= now:
                rec["status"] = "EXPIRED"
                for sku, qty in rec["items"].items():
                    stock[sku] += qty
                expired_ids.append(rid)

    for op in ops:
        ts = op["ts"]
        sweep(ts)
        kind = op["op"]
        rid = op["res_id"]

        if kind == "RESERVE":
            raw_ttl = op.get("ttl")
            ttl = default_ttl if raw_ttl is None else raw_ttl
            items = op.get("items") or {}
            can_hold = (
                ttl > 0
                and rid not in reservations
                and len(items) > 0
                and all(qty > 0 and stock.get(sku, 0) >= qty for sku, qty in items.items())
            )
            if can_hold:
                for sku, qty in items.items():
                    stock[sku] -= qty
                reservations[rid] = {"status": "HELD", "items": dict(items), "expires_at": ts + ttl}
                events.append({"res_id": rid, "status": "HELD"})
            else:
                events.append({"res_id": rid, "status": "REJECTED"})
        elif kind == "EXTEND":
            rec = reservations.get(rid)
            extra = op.get("extra_ttl", 0)
            if rec and rec["status"] == "HELD" and extra > 0:
                rec["expires_at"] += extra
                events.append({"res_id": rid, "status": "EXTENDED"})
            else:
                events.append({"res_id": rid, "status": "FAILED"})
        elif kind == "CONFIRM":
            rec = reservations.get(rid)
            if rec and rec["status"] == "HELD":
                rec["status"] = "CONFIRMED"
                events.append({"res_id": rid, "status": "CONFIRMED"})
            else:
                events.append({"res_id": rid, "status": "FAILED"})
        elif kind == "CANCEL":
            rec = reservations.get(rid)
            if rec and rec["status"] == "HELD":
                rec["status"] = "CANCELLED"
                for sku, qty in rec["items"].items():
                    stock[sku] += qty
                events.append({"res_id": rid, "status": "CANCELLED"})
            else:
                events.append({"res_id": rid, "status": "FAILED"})

    expired_ids.sort()
    return {"events": events, "expired_ids": expired_ids, "remaining_stock": stock}
""",
                        "javascript": """function processTtlReservations(initialStock, defaultTtl, ops) {
  const stock = { ...initialStock };
  const reservations = new Map();
  const events = [];
  const expiredIds = [];

  function sweep(now) {
    for (const [rid, rec] of Array.from(reservations.entries())) {
      if (rec.status === "HELD" && rec.expires_at <= now) {
        rec.status = "EXPIRED";
        for (const [sku, qty] of Object.entries(rec.items)) {
          stock[sku] += qty;
        }
        expiredIds.push(rid);
      }
    }
  }

  for (const op of ops) {
    const ts = op.ts;
    sweep(ts);
    const kind = op.op;
    const rid = op.res_id;

    if (kind === "RESERVE") {
      const ttl = op.ttl === undefined || op.ttl === null ? defaultTtl : op.ttl;
      const items = op.items || {};
      const entries = Object.entries(items);
      let canHold = ttl > 0 && !reservations.has(rid) && entries.length > 0;
      if (canHold) {
        for (const [sku, qty] of entries) {
          const avail = Object.prototype.hasOwnProperty.call(stock, sku) ? stock[sku] : 0;
          if (qty <= 0 || avail < qty) {
            canHold = false;
            break;
          }
        }
      }
      if (canHold) {
        for (const [sku, qty] of entries) stock[sku] -= qty;
        reservations.set(rid, { status: "HELD", items: { ...items }, expires_at: ts + ttl });
        events.push({ res_id: rid, status: "HELD" });
      } else {
        events.push({ res_id: rid, status: "REJECTED" });
      }
    } else if (kind === "EXTEND") {
      const rec = reservations.get(rid);
      const extra = op.extra_ttl || 0;
      if (rec && rec.status === "HELD" && extra > 0) {
        rec.expires_at += extra;
        events.push({ res_id: rid, status: "EXTENDED" });
      } else {
        events.push({ res_id: rid, status: "FAILED" });
      }
    } else if (kind === "CONFIRM") {
      const rec = reservations.get(rid);
      if (rec && rec.status === "HELD") {
        rec.status = "CONFIRMED";
        events.push({ res_id: rid, status: "CONFIRMED" });
      } else {
        events.push({ res_id: rid, status: "FAILED" });
      }
    } else if (kind === "CANCEL") {
      const rec = reservations.get(rid);
      if (rec && rec.status === "HELD") {
        rec.status = "CANCELLED";
        for (const [sku, qty] of Object.entries(rec.items)) stock[sku] += qty;
        events.push({ res_id: rid, status: "CANCELLED" });
      } else {
        events.push({ res_id: rid, status: "FAILED" });
      }
    }
  }

  expiredIds.sort();
  return { events, expired_ids: expiredIds, remaining_stock: stock };
}
""",
                        "typescript": """function processTtlReservations(
  initialStock: Record<string, number>,
  defaultTtl: number,
  ops: Array<Record<string, any>>
): Record<string, any> {
  const stock: Record<string, number> = { ...initialStock };
  const reservations = new Map<string, { status: string; items: Record<string, number>; expires_at: number }>();
  const events: Array<{ res_id: string; status: string }> = [];
  const expiredIds: string[] = [];

  function sweep(now: number): void {
    for (const [rid, rec] of Array.from(reservations.entries())) {
      if (rec.status === "HELD" && rec.expires_at <= now) {
        rec.status = "EXPIRED";
        for (const [sku, qty] of Object.entries(rec.items)) {
          stock[sku] += qty;
        }
        expiredIds.push(rid);
      }
    }
  }

  for (const op of ops) {
    const ts: number = op.ts;
    sweep(ts);
    const kind: string = op.op;
    const rid: string = op.res_id;

    if (kind === "RESERVE") {
      const ttl: number = op.ttl === undefined || op.ttl === null ? defaultTtl : op.ttl;
      const items: Record<string, number> = op.items || {};
      const entries = Object.entries(items);
      let canHold = ttl > 0 && !reservations.has(rid) && entries.length > 0;
      if (canHold) {
        for (const [sku, qty] of entries) {
          const avail = Object.prototype.hasOwnProperty.call(stock, sku) ? stock[sku] : 0;
          if (qty <= 0 || avail < qty) {
            canHold = false;
            break;
          }
        }
      }
      if (canHold) {
        for (const [sku, qty] of entries) stock[sku] -= qty;
        reservations.set(rid, { status: "HELD", items: { ...items }, expires_at: ts + ttl });
        events.push({ res_id: rid, status: "HELD" });
      } else {
        events.push({ res_id: rid, status: "REJECTED" });
      }
    } else if (kind === "EXTEND") {
      const rec = reservations.get(rid);
      const extra: number = op.extra_ttl || 0;
      if (rec && rec.status === "HELD" && extra > 0) {
        rec.expires_at += extra;
        events.push({ res_id: rid, status: "EXTENDED" });
      } else {
        events.push({ res_id: rid, status: "FAILED" });
      }
    } else if (kind === "CONFIRM") {
      const rec = reservations.get(rid);
      if (rec && rec.status === "HELD") {
        rec.status = "CONFIRMED";
        events.push({ res_id: rid, status: "CONFIRMED" });
      } else {
        events.push({ res_id: rid, status: "FAILED" });
      }
    } else if (kind === "CANCEL") {
      const rec = reservations.get(rid);
      if (rec && rec.status === "HELD") {
        rec.status = "CANCELLED";
        for (const [sku, qty] of Object.entries(rec.items)) stock[sku] += qty;
        events.push({ res_id: rid, status: "CANCELLED" });
      } else {
        events.push({ res_id: rid, status: "FAILED" });
      }
    }
  }

  expiredIds.sort();
  return { events, expired_ids: expiredIds, remaining_stock: stock };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "expiry_reclaims_stock_and_extend_pushes_deadline",
                            "args": [
                                {"gpu": 1},
                                10,
                                [
                                    {"op": "RESERVE", "res_id": "r1", "items": {"gpu": 1}, "ts": 0},
                                    {"op": "RESERVE", "res_id": "r2", "items": {"gpu": 1}, "ts": 10},
                                    {"op": "CONFIRM", "res_id": "r1", "ts": 11},
                                    {"op": "EXTEND", "res_id": "r2", "extra_ttl": 5, "ts": 19},
                                    {"op": "CONFIRM", "res_id": "r2", "ts": 24},
                                ],
                            ],
                            "expected": {
                                "events": [
                                    {"res_id": "r1", "status": "HELD"},
                                    {"res_id": "r2", "status": "HELD"},
                                    {"res_id": "r1", "status": "FAILED"},
                                    {"res_id": "r2", "status": "EXTENDED"},
                                    {"res_id": "r2", "status": "CONFIRMED"},
                                ],
                                "expired_ids": ["r1"],
                                "remaining_stock": {"gpu": 0},
                            },
                        },
                        {
                            "name": "custom_ttl_and_confirmed_does_not_expire",
                            "args": [
                                {"item": 2},
                                10,
                                [
                                    {"op": "RESERVE", "res_id": "short", "items": {"item": 1}, "ts": 0, "ttl": 3},
                                    {"op": "RESERVE", "res_id": "conf", "items": {"item": 1}, "ts": 0, "ttl": 3},
                                    {"op": "CONFIRM", "res_id": "conf", "ts": 2},
                                    {"op": "EXTEND", "res_id": "short", "extra_ttl": 10, "ts": 3},
                                ],
                            ],
                            "expected": {
                                "events": [
                                    {"res_id": "short", "status": "HELD"},
                                    {"res_id": "conf", "status": "HELD"},
                                    {"res_id": "conf", "status": "CONFIRMED"},
                                    {"res_id": "short", "status": "FAILED"},
                                ],
                                "expired_ids": ["short"],
                                "remaining_stock": {"item": 1},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "extend_adds_to_expires_at_not_current_ts",
                            "args": [
                                {"sku": 1},
                                10,
                                [
                                    {"op": "RESERVE", "res_id": "r1", "items": {"sku": 1}, "ts": 0},
                                    {"op": "EXTEND", "res_id": "r1", "extra_ttl": 5, "ts": 2},
                                    {"op": "CONFIRM", "res_id": "r1", "ts": 14},
                                ],
                            ],
                            "expected": {
                                "events": [
                                    {"res_id": "r1", "status": "HELD"},
                                    {"res_id": "r1", "status": "EXTENDED"},
                                    {"res_id": "r1", "status": "CONFIRMED"},
                                ],
                                "expired_ids": [],
                                "remaining_stock": {"sku": 0},
                            },
                        },
                        {
                            "name": "zero_ttl_rejected_and_multiple_expiries_sorted",
                            "args": [
                                {"sku": 2},
                                5,
                                [
                                    {"op": "RESERVE", "res_id": "z_bad", "items": {"sku": 1}, "ts": 0, "ttl": 0},
                                    {"op": "RESERVE", "res_id": "b", "items": {"sku": 1}, "ts": 1},
                                    {"op": "RESERVE", "res_id": "a", "items": {"sku": 1}, "ts": 2},
                                    {"op": "RESERVE", "res_id": "c", "items": {"sku": 2}, "ts": 10},
                                ],
                            ],
                            "expected": {
                                "events": [
                                    {"res_id": "z_bad", "status": "REJECTED"},
                                    {"res_id": "b", "status": "HELD"},
                                    {"res_id": "a", "status": "HELD"},
                                    {"res_id": "c", "status": "HELD"},
                                ],
                                "expired_ids": ["a", "b"],
                                "remaining_stock": {"sku": 0},
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N * R) (or O(N log R) with min-heap on expires_at)", "space": "O(R + S)"},
                    "hint_ladder": [
                        "Run an expiry sweep helper at the start of every op using `rec['expires_at'] <= ts`.",
                        "Only sweep records whose status is still `'HELD'`, restoring their stock and appending their IDs to `expired_ids`.",
                        "On `EXTEND`, increment `rec['expires_at'] += extra_ttl` (after the sweep has verified it is still unexpired).",
                    ],
                    "hint_ladder_zh": [
                        "在每条操作开始前先调用过期回收函数，检查 `status == 'HELD'` 且 `expires_at <= ts`。",
                        "回收时返还库存并将状态改为 `EXPIRED`，记录到 `expired_ids`。",
                        "`EXTEND` 在回收之后执行，将原 `expires_at` 加上 `extra_ttl`。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Flash-Sale Waitlist Auto-Fulfillment & Per-User Purchase Caps",
                    "title_zh": "Part 3：秒杀候补队列自动递补与单人限购控制",
                    "prompt_markdown_en": """### Background
To deter scalpers during a flash sale, each SKU enforces a strict **per-user purchase cap** across active holds and confirmed orders. When stock runs out, eligible buyers can join a **FIFO waitlist** that auto-promotes into `"HELD"` reservations whenever stock is freed by expirations, cancellations, or restocks.

### Problem Statement
Write `run_flash_sale_coordinator(initial_stock, user_caps, default_ttl, ops)` (JS/TS: `runFlashSaleCoordinator(...)`):
- `initial_stock`: dict `{sku: int}`.
- `user_caps`: dict `{sku: max_qty_per_user}` (if a SKU is omitted from `user_caps`, there is no per-user cap for that SKU).
  - A user's `used_quota[(user_id, sku)]` equals the total quantity across their currently `"HELD"` and `"CONFIRMED"` reservations for that SKU.
  - `"CANCELLED"` and `"EXPIRED"` reservations refund their quantity back to `used_quota`. Waitlisted entries do **not** consume `used_quota` until promoted.
- `default_ttl`: positive integer lease duration for every new or auto-promoted `"HELD"` reservation (`expires_at = ts + default_ttl`).

Exact processing order at each op's timestamp `ts` (non-decreasing):
1. **Expiry sweep + Waitlist promotion**:
   - First expire all `"HELD"` reservations with `expires_at <= ts`: mark `"EXPIRED"`, restore `available[sku]` and `used_quota[(user_id, sku)]`, and collect all affected `sku`s.
   - For each affected `sku` in **alphabetical order**, run `promote_waitlist(sku, ts)`:
     - Scan `waitlist[sku]` from oldest to newest (FIFO):
       - If `available[sku] < entry.qty`: keep `entry` in the waitlist in its original position and continue checking later entries.
       - Else (`available[sku] >= entry.qty`):
         - If `sku` has a cap and `used_quota[(entry.user_id, sku)] + entry.qty > user_caps[sku]`: **remove** `entry` from the waitlist and set its state to `"DROPPED_CAP"`.
         - Otherwise: **remove** `entry` from the waitlist, deduct `available[sku] -= entry.qty`, add `used_quota += entry.qty`, create a `"HELD"` reservation expiring at `ts + default_ttl`, and append `entry.res_id` to `auto_fulfilled`.
2. **Execute op at `ts`** (recording one status string per op in `op_statuses`):
   - `{"op": "RESERVE", "res_id": str, "user_id": str, "sku": str, "qty": int, "ts": int, "join_waitlist": bool}`:
     - If `sku not in initial_stock` or `qty <= 0` or `res_id` was already seen: status `"REJECTED"`.
     - Else if `sku in user_caps` and `used_quota[(user_id, sku)] + qty > user_caps[sku]`: status `"CAP_EXCEEDED"`.
     - Else if `available[sku] >= qty`: deduct stock, add `used_quota`, create `"HELD"` (`expires_at = ts + default_ttl`) -> status `"HELD"`.
     - Else if `join_waitlist` is `True`: append to `waitlist[sku]`, record state `"WAITLISTED"` -> status `"WAITLISTED"`.
     - Else: status `"OUT_OF_STOCK"`.
   - `{"op": "CONFIRM", "res_id": str, "ts": int}`:
     - If `"HELD"`, transition to `"CONFIRMED"` -> `"CONFIRMED"`; else `"FAILED"`.
   - `{"op": "CANCEL", "res_id": str, "ts": int}`:
     - If `"HELD"`, mark `"CANCELLED"`, restore stock & `used_quota`, immediately call `promote_waitlist(sku, ts)` -> `"CANCELLED"`; else `"FAILED"`.
   - `{"op": "RESTOCK", "sku": str, "qty": int, "ts": int}`:
     - If `sku in initial_stock` and `qty > 0`, add `qty` to `available[sku]`, immediately call `promote_waitlist(sku, ts)` -> `"RESTOCKED"`; else `"FAILED"`.

Return:
```json
{
  "op_statuses": ["HELD", "WAITLISTED", ...],
  "auto_fulfilled": ["r2", ...],
  "final_states": {"r1": "CANCELLED", "r2": "HELD"},
  "remaining_stock": {"gpu": 0}
}
```
- `final_states` includes every `res_id` that entered `"HELD"` or `"WAITLISTED"` (showing its final state: `"HELD"`, `"CONFIRMED"`, `"CANCELLED"`, `"EXPIRED"`, `"WAITLISTED"`, or `"DROPPED_CAP"`). Immediately rejected/cap-exceeded/out-of-stock requests are omitted from `final_states`.

### Example
```text
initial_stock = {"gpu": 1}, user_caps = {"gpu": 1}, default_ttl = 10
ops = [
  {"op": "RESERVE", "res_id": "r1", "user_id": "u1", "sku": "gpu", "qty": 1, "ts": 0, "join_waitlist": False},
  {"op": "RESERVE", "res_id": "r2", "user_id": "u2", "sku": "gpu", "qty": 1, "ts": 1, "join_waitlist": True},
  {"op": "RESERVE", "res_id": "r3", "user_id": "u2", "sku": "gpu", "qty": 1, "ts": 2, "join_waitlist": True},
  {"op": "RESERVE", "res_id": "r4", "user_id": "u3", "sku": "gpu", "qty": 1, "ts": 3, "join_waitlist": True},
  {"op": "RESTOCK", "sku": "gpu", "qty": 2, "ts": 4}
]
At t=4 RESTOCK (+2): r2 (u2) promoted (u2 quota=1, stock=1) -> r3 (u2) exceeds cap=1 so DROPPED_CAP -> r4 (u3) promoted (stock=0)!
Output:
  op_statuses: ["HELD", "WAITLISTED", "WAITLISTED", "WAITLISTED", "RESTOCKED"]
  auto_fulfilled: ["r2", "r4"]
  final_states: {"r1": "HELD", "r2": "HELD", "r3": "DROPPED_CAP", "r4": "HELD"}
  remaining_stock: {"gpu": 0}
```""",
                    "prompt_markdown_zh": """### 背景
为了在秒杀中拦截黄牛并最大化成交率，系统为每个 SKU 设置了**单人限购上限（user_caps）**，同时在售罄时允许用户进入 **FIFO 候补队列**，每当库存因超时释放、主动取消或补货而回流时自动按先来后到递补为预占单。

### 题目要求
实现 `run_flash_sale_coordinator(initial_stock, user_caps, default_ttl, ops)`（JS/TS 为 `runFlashSaleCoordinator`）：
- `used_quota[(user_id, sku)]` 统计该用户在该 SKU 上所有处于 `"HELD"` 与 `"CONFIRMED"` 状态的总数量；取消或过期时释放额度，候补期间暂不扣额度。
- 每条操作在时间戳 `ts` 的执行顺序：
  1. **先清理过期并触发递补**：释放所有 `expires_at <= ts` 的 `"HELD"` 预占（恢复库存与用户额度），对所有受影响的 SKU 按字典序依次执行 `promote_waitlist(sku, ts)`。
     - `promote_waitlist(sku, ts)` 按 FIFO 扫描候补队列：若当前库存 `< entry.qty` 则保留在队列原位继续看下一条；若库存足够但递增后超出 `user_caps[sku]`，移出队列并标记状态 `"DROPPED_CAP"`；否则扣库存与额度、创建 `expires_at = ts + default_ttl` 的 `"HELD"` 预占，并将 `res_id` 追加到 `auto_fulfilled`。
  2. **再执行当前操作**（每条操作向 `op_statuses` 追加 1 个状态字符串）：
     - `RESERVE`：依次校验合法性（`"REJECTED"`）-> 限购（`"CAP_EXCEEDED"`）-> 库存充足直接 `"HELD"` -> 库存不足时若 `join_waitlist=True` 入候补（`"WAITLISTED"`）否则 `"OUT_OF_STOCK"`。
     - `CONFIRM`：`"HELD"` -> `"CONFIRMED"`，否则 `"FAILED"`。
     - `CANCEL`：`"HELD"` -> `"CANCELLED"`（归还库存与额度并立即触发 `promote_waitlist`），否则 `"FAILED"`。
     - `RESTOCK`：合法补货后立即触发 `promote_waitlist` 并返回 `"RESTOCKED"`，否则 `"FAILED"`。

返回 `{"op_statuses": [...], "auto_fulfilled": [...], "final_states": {...}, "remaining_stock": {...}}`（`final_states` 仅收录曾经进入 `"HELD"` 或 `"WAITLISTED"` 的 `res_id` 最终状态）。""",
                    "glossary_en": {
                        "waitlist auto-fulfillment": "Automatically converting queued buyers into active inventory holds the moment stock becomes available.",
                        "per-user purchase cap": "Anti-scalping limit bounding the total units a single account may hold or buy during a flash sale.",
                    },
                    "glossary_zh": {
                        "候补自动递补": "一旦有库存释放或补货，自动将排队中的候补订单转为有效库存预占。",
                        "单人限购上限 (Per-User Cap)": "防止黄牛囤货的账户级购买与预占总量限制。",
                    },
                    "reading_traps": [
                        "Always re-check per-user cap at waitlist promotion time: a user with two waitlisted entries may hit their cap after the first promotes",
                        "Expire all HELD reservations first at timestamp ts, then run waitlist promotion per affected SKU in sorted order BEFORE handling the op at ts",
                        "When a larger waitlist entry doesn't fit remaining stock, leave it in the queue and continue scanning smaller entries behind it",
                    ],
                    "entry_function": {
                        "python": "run_flash_sale_coordinator",
                        "javascript": "runFlashSaleCoordinator",
                        "typescript": "runFlashSaleCoordinator",
                    },
                    "starter_code": {
                        "python": """def run_flash_sale_coordinator(
    initial_stock: dict[str, int],
    user_caps: dict[str, int],
    default_ttl: int,
    ops: list[dict],
) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function runFlashSaleCoordinator(initialStock, userCaps, defaultTtl, ops) {
  // Write your solution here
}
""",
                        "typescript": """function runFlashSaleCoordinator(
  initialStock: Record<string, number>,
  userCaps: Record<string, number>,
  defaultTtl: number,
  ops: Array<Record<string, any>>
): Record<string, any> {
  // Write your solution here
  return { op_statuses: [], auto_fulfilled: [], final_states: {}, remaining_stock: {} };
}
""",
                    },
                    "reference_solution": {
                        "python": """def run_flash_sale_coordinator(
    initial_stock: dict[str, int],
    user_caps: dict[str, int],
    default_ttl: int,
    ops: list[dict],
) -> dict:
    stock = dict(initial_stock)
    used_quota: dict[tuple[str, str], int] = {}
    reservations: dict[str, dict] = {}
    waitlists: dict[str, list[dict]] = {sku: [] for sku in stock}
    final_states: dict[str, str] = {}
    seen_res_ids: set[str] = set()
    op_statuses: list[str] = []
    auto_fulfilled: list[str] = []

    def exceeds_cap(uid: str, sku: str, qty: int) -> bool:
        if sku not in user_caps:
            return False
        return used_quota.get((uid, sku), 0) + qty > user_caps[sku]

    def promote_waitlist(sku: str, now: int) -> None:
        q = waitlists.get(sku)
        if not q:
            return
        remaining_q: list[dict] = []
        for entry in q:
            qty = entry["qty"]
            uid = entry["user_id"]
            rid = entry["res_id"]
            if stock[sku] < qty:
                remaining_q.append(entry)
                continue
            if exceeds_cap(uid, sku, qty):
                final_states[rid] = "DROPPED_CAP"
                continue
            stock[sku] -= qty
            used_quota[(uid, sku)] = used_quota.get((uid, sku), 0) + qty
            reservations[rid] = {
                "status": "HELD",
                "user_id": uid,
                "sku": sku,
                "qty": qty,
                "expires_at": now + default_ttl,
            }
            final_states[rid] = "HELD"
            auto_fulfilled.append(rid)
        waitlists[sku] = remaining_q

    def sweep(now: int) -> None:
        affected: set[str] = set()
        for rid, rec in reservations.items():
            if rec["status"] == "HELD" and rec["expires_at"] <= now:
                rec["status"] = "EXPIRED"
                final_states[rid] = "EXPIRED"
                sku = rec["sku"]
                uid = rec["user_id"]
                qty = rec["qty"]
                stock[sku] += qty
                used_quota[(uid, sku)] -= qty
                affected.add(sku)
        for sku in sorted(affected):
            promote_waitlist(sku, now)

    for op in ops:
        ts = op["ts"]
        sweep(ts)
        kind = op["op"]

        if kind == "RESERVE":
            rid = op["res_id"]
            uid = op["user_id"]
            sku = op["sku"]
            qty = op["qty"]
            join_wl = bool(op.get("join_waitlist", False))
            if sku not in stock or qty <= 0 or rid in seen_res_ids:
                op_statuses.append("REJECTED")
                continue
            seen_res_ids.add(rid)
            if exceeds_cap(uid, sku, qty):
                op_statuses.append("CAP_EXCEEDED")
            elif stock[sku] >= qty:
                stock[sku] -= qty
                used_quota[(uid, sku)] = used_quota.get((uid, sku), 0) + qty
                reservations[rid] = {
                    "status": "HELD",
                    "user_id": uid,
                    "sku": sku,
                    "qty": qty,
                    "expires_at": ts + default_ttl,
                }
                final_states[rid] = "HELD"
                op_statuses.append("HELD")
            elif join_wl:
                waitlists[sku].append({"res_id": rid, "user_id": uid, "sku": sku, "qty": qty})
                final_states[rid] = "WAITLISTED"
                op_statuses.append("WAITLISTED")
            else:
                op_statuses.append("OUT_OF_STOCK")
        elif kind == "CONFIRM":
            rid = op["res_id"]
            rec = reservations.get(rid)
            if rec and rec["status"] == "HELD":
                rec["status"] = "CONFIRMED"
                final_states[rid] = "CONFIRMED"
                op_statuses.append("CONFIRMED")
            else:
                op_statuses.append("FAILED")
        elif kind == "CANCEL":
            rid = op["res_id"]
            rec = reservations.get(rid)
            if rec and rec["status"] == "HELD":
                rec["status"] = "CANCELLED"
                final_states[rid] = "CANCELLED"
                sku = rec["sku"]
                uid = rec["user_id"]
                qty = rec["qty"]
                stock[sku] += qty
                used_quota[(uid, sku)] -= qty
                promote_waitlist(sku, ts)
                op_statuses.append("CANCELLED")
            else:
                op_statuses.append("FAILED")
        elif kind == "RESTOCK":
            sku = op["sku"]
            qty = op["qty"]
            if sku in stock and qty > 0:
                stock[sku] += qty
                promote_waitlist(sku, ts)
                op_statuses.append("RESTOCKED")
            else:
                op_statuses.append("FAILED")

    return {
        "op_statuses": op_statuses,
        "auto_fulfilled": auto_fulfilled,
        "final_states": final_states,
        "remaining_stock": stock,
    }
""",
                        "javascript": """function runFlashSaleCoordinator(initialStock, userCaps, defaultTtl, ops) {
  const stock = { ...initialStock };
  const usedQuota = new Map();
  const reservations = new Map();
  const waitlists = new Map();
  for (const sku of Object.keys(stock)) waitlists.set(sku, []);
  const finalStates = {};
  const seenResIds = new Set();
  const opStatuses = [];
  const autoFulfilled = [];

  const qKey = (uid, sku) => `${uid}\\u0000${sku}`;
  const getQuota = (uid, sku) => usedQuota.get(qKey(uid, sku)) || 0;
  const addQuota = (uid, sku, delta) => usedQuota.set(qKey(uid, sku), getQuota(uid, sku) + delta);
  const exceedsCap = (uid, sku, qty) =>
    Object.prototype.hasOwnProperty.call(userCaps, sku) && getQuota(uid, sku) + qty > userCaps[sku];

  function promoteWaitlist(sku, now) {
    const q = waitlists.get(sku);
    if (!q || q.length === 0) return;
    const remaining = [];
    for (const entry of q) {
      if (stock[sku] < entry.qty) {
        remaining.push(entry);
        continue;
      }
      if (exceedsCap(entry.user_id, sku, entry.qty)) {
        finalStates[entry.res_id] = "DROPPED_CAP";
        continue;
      }
      stock[sku] -= entry.qty;
      addQuota(entry.user_id, sku, entry.qty);
      reservations.set(entry.res_id, {
        status: "HELD",
        user_id: entry.user_id,
        sku,
        qty: entry.qty,
        expires_at: now + defaultTtl,
      });
      finalStates[entry.res_id] = "HELD";
      autoFulfilled.push(entry.res_id);
    }
    waitlists.set(sku, remaining);
  }

  function sweep(now) {
    const affected = new Set();
    for (const [rid, rec] of Array.from(reservations.entries())) {
      if (rec.status === "HELD" && rec.expires_at <= now) {
        rec.status = "EXPIRED";
        finalStates[rid] = "EXPIRED";
        stock[rec.sku] += rec.qty;
        addQuota(rec.user_id, rec.sku, -rec.qty);
        affected.add(rec.sku);
      }
    }
    for (const sku of Array.from(affected).sort()) {
      promoteWaitlist(sku, now);
    }
  }

  for (const op of ops) {
    const ts = op.ts;
    sweep(ts);
    const kind = op.op;
    if (kind === "RESERVE") {
      const rid = op.res_id;
      const uid = op.user_id;
      const sku = op.sku;
      const qty = op.qty;
      const joinWl = Boolean(op.join_waitlist);
      if (!Object.prototype.hasOwnProperty.call(stock, sku) || qty <= 0 || seenResIds.has(rid)) {
        opStatuses.push("REJECTED");
        continue;
      }
      seenResIds.add(rid);
      if (exceedsCap(uid, sku, qty)) {
        opStatuses.push("CAP_EXCEEDED");
      } else if (stock[sku] >= qty) {
        stock[sku] -= qty;
        addQuota(uid, sku, qty);
        reservations.set(rid, { status: "HELD", user_id: uid, sku, qty, expires_at: ts + defaultTtl });
        finalStates[rid] = "HELD";
        opStatuses.push("HELD");
      } else if (joinWl) {
        waitlists.get(sku).push({ res_id: rid, user_id: uid, sku, qty });
        finalStates[rid] = "WAITLISTED";
        opStatuses.push("WAITLISTED");
      } else {
        opStatuses.push("OUT_OF_STOCK");
      }
    } else if (kind === "CONFIRM") {
      const rec = reservations.get(op.res_id);
      if (rec && rec.status === "HELD") {
        rec.status = "CONFIRMED";
        finalStates[op.res_id] = "CONFIRMED";
        opStatuses.push("CONFIRMED");
      } else {
        opStatuses.push("FAILED");
      }
    } else if (kind === "CANCEL") {
      const rec = reservations.get(op.res_id);
      if (rec && rec.status === "HELD") {
        rec.status = "CANCELLED";
        finalStates[op.res_id] = "CANCELLED";
        stock[rec.sku] += rec.qty;
        addQuota(rec.user_id, rec.sku, -rec.qty);
        promoteWaitlist(rec.sku, ts);
        opStatuses.push("CANCELLED");
      } else {
        opStatuses.push("FAILED");
      }
    } else if (kind === "RESTOCK") {
      if (Object.prototype.hasOwnProperty.call(stock, op.sku) && op.qty > 0) {
        stock[op.sku] += op.qty;
        promoteWaitlist(op.sku, ts);
        opStatuses.push("RESTOCKED");
      } else {
        opStatuses.push("FAILED");
      }
    }
  }

  return {
    op_statuses: opStatuses,
    auto_fulfilled: autoFulfilled,
    final_states: finalStates,
    remaining_stock: stock,
  };
}
""",
                        "typescript": """function runFlashSaleCoordinator(
  initialStock: Record<string, number>,
  userCaps: Record<string, number>,
  defaultTtl: number,
  ops: Array<Record<string, any>>
): Record<string, any> {
  interface ResRec {
    status: string;
    user_id: string;
    sku: string;
    qty: number;
    expires_at: number;
  }
  interface WlEntry {
    res_id: string;
    user_id: string;
    sku: string;
    qty: number;
  }
  const stock: Record<string, number> = { ...initialStock };
  const usedQuota = new Map<string, number>();
  const reservations = new Map<string, ResRec>();
  const waitlists = new Map<string, WlEntry[]>();
  for (const sku of Object.keys(stock)) waitlists.set(sku, []);
  const finalStates: Record<string, string> = {};
  const seenResIds = new Set<string>();
  const opStatuses: string[] = [];
  const autoFulfilled: string[] = [];

  const qKey = (uid: string, sku: string): string => `${uid}\\u0000${sku}`;
  const getQuota = (uid: string, sku: string): number => usedQuota.get(qKey(uid, sku)) || 0;
  const addQuota = (uid: string, sku: string, delta: number): void => {
    usedQuota.set(qKey(uid, sku), getQuota(uid, sku) + delta);
  };
  const exceedsCap = (uid: string, sku: string, qty: number): boolean =>
    Object.prototype.hasOwnProperty.call(userCaps, sku) && getQuota(uid, sku) + qty > userCaps[sku];

  function promoteWaitlist(sku: string, now: number): void {
    const q = waitlists.get(sku);
    if (!q || q.length === 0) return;
    const remaining: WlEntry[] = [];
    for (const entry of q) {
      if (stock[sku] < entry.qty) {
        remaining.push(entry);
        continue;
      }
      if (exceedsCap(entry.user_id, sku, entry.qty)) {
        finalStates[entry.res_id] = "DROPPED_CAP";
        continue;
      }
      stock[sku] -= entry.qty;
      addQuota(entry.user_id, sku, entry.qty);
      reservations.set(entry.res_id, {
        status: "HELD",
        user_id: entry.user_id,
        sku,
        qty: entry.qty,
        expires_at: now + defaultTtl,
      });
      finalStates[entry.res_id] = "HELD";
      autoFulfilled.push(entry.res_id);
    }
    waitlists.set(sku, remaining);
  }

  function sweep(now: number): void {
    const affected = new Set<string>();
    for (const [rid, rec] of Array.from(reservations.entries())) {
      if (rec.status === "HELD" && rec.expires_at <= now) {
        rec.status = "EXPIRED";
        finalStates[rid] = "EXPIRED";
        stock[rec.sku] += rec.qty;
        addQuota(rec.user_id, rec.sku, -rec.qty);
        affected.add(rec.sku);
      }
    }
    for (const sku of Array.from(affected).sort()) {
      promoteWaitlist(sku, now);
    }
  }

  for (const op of ops) {
    const ts: number = op.ts;
    sweep(ts);
    const kind: string = op.op;
    if (kind === "RESERVE") {
      const rid: string = op.res_id;
      const uid: string = op.user_id;
      const sku: string = op.sku;
      const qty: number = op.qty;
      const joinWl = Boolean(op.join_waitlist);
      if (!Object.prototype.hasOwnProperty.call(stock, sku) || qty <= 0 || seenResIds.has(rid)) {
        opStatuses.push("REJECTED");
        continue;
      }
      seenResIds.add(rid);
      if (exceedsCap(uid, sku, qty)) {
        opStatuses.push("CAP_EXCEEDED");
      } else if (stock[sku] >= qty) {
        stock[sku] -= qty;
        addQuota(uid, sku, qty);
        reservations.set(rid, { status: "HELD", user_id: uid, sku, qty, expires_at: ts + defaultTtl });
        finalStates[rid] = "HELD";
        opStatuses.push("HELD");
      } else if (joinWl) {
        waitlists.get(sku)!.push({ res_id: rid, user_id: uid, sku, qty });
        finalStates[rid] = "WAITLISTED";
        opStatuses.push("WAITLISTED");
      } else {
        opStatuses.push("OUT_OF_STOCK");
      }
    } else if (kind === "CONFIRM") {
      const rec = reservations.get(op.res_id);
      if (rec && rec.status === "HELD") {
        rec.status = "CONFIRMED";
        finalStates[op.res_id] = "CONFIRMED";
        opStatuses.push("CONFIRMED");
      } else {
        opStatuses.push("FAILED");
      }
    } else if (kind === "CANCEL") {
      const rec = reservations.get(op.res_id);
      if (rec && rec.status === "HELD") {
        rec.status = "CANCELLED";
        finalStates[op.res_id] = "CANCELLED";
        stock[rec.sku] += rec.qty;
        addQuota(rec.user_id, rec.sku, -rec.qty);
        promoteWaitlist(rec.sku, ts);
        opStatuses.push("CANCELLED");
      } else {
        opStatuses.push("FAILED");
      }
    } else if (kind === "RESTOCK") {
      if (Object.prototype.hasOwnProperty.call(stock, op.sku) && op.qty > 0) {
        stock[op.sku] += op.qty;
        promoteWaitlist(op.sku, ts);
        opStatuses.push("RESTOCKED");
      } else {
        opStatuses.push("FAILED");
      }
    }
  }

  return {
    op_statuses: opStatuses,
    auto_fulfilled: autoFulfilled,
    final_states: finalStates,
    remaining_stock: stock,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "restock_promotes_waitlist_and_drops_cap_exceeded_duplicate",
                            "args": [
                                {"gpu": 1},
                                {"gpu": 1},
                                10,
                                [
                                    {"op": "RESERVE", "res_id": "r1", "user_id": "u1", "sku": "gpu", "qty": 1, "ts": 0, "join_waitlist": False},
                                    {"op": "RESERVE", "res_id": "r2", "user_id": "u2", "sku": "gpu", "qty": 1, "ts": 1, "join_waitlist": True},
                                    {"op": "RESERVE", "res_id": "r3", "user_id": "u2", "sku": "gpu", "qty": 1, "ts": 2, "join_waitlist": True},
                                    {"op": "RESERVE", "res_id": "r4", "user_id": "u3", "sku": "gpu", "qty": 1, "ts": 3, "join_waitlist": True},
                                    {"op": "RESTOCK", "sku": "gpu", "qty": 2, "ts": 4},
                                ],
                            ],
                            "expected": {
                                "op_statuses": ["HELD", "WAITLISTED", "WAITLISTED", "WAITLISTED", "RESTOCKED"],
                                "auto_fulfilled": ["r2", "r4"],
                                "final_states": {"r1": "HELD", "r2": "HELD", "r3": "DROPPED_CAP", "r4": "HELD"},
                                "remaining_stock": {"gpu": 0},
                            },
                        },
                        {
                            "name": "expiry_and_cancel_trigger_skip_oversized_waitlist_promotion",
                            "args": [
                                {"shoe": 2},
                                {"shoe": 3},
                                10,
                                [
                                    {"op": "RESERVE", "res_id": "r1", "user_id": "u1", "sku": "shoe", "qty": 1, "ts": 0, "join_waitlist": False},
                                    {"op": "RESERVE", "res_id": "r2", "user_id": "u2", "sku": "shoe", "qty": 1, "ts": 2, "join_waitlist": False},
                                    {"op": "RESERVE", "res_id": "w_big", "user_id": "u3", "sku": "shoe", "qty": 2, "ts": 3, "join_waitlist": True},
                                    {"op": "RESERVE", "res_id": "w_small", "user_id": "u4", "sku": "shoe", "qty": 1, "ts": 4, "join_waitlist": True},
                                    {"op": "CONFIRM", "res_id": "r2", "ts": 10},
                                    {"op": "CONFIRM", "res_id": "w_small", "ts": 12},
                                ],
                            ],
                            "expected": {
                                "op_statuses": ["HELD", "HELD", "WAITLISTED", "WAITLISTED", "CONFIRMED", "CONFIRMED"],
                                "auto_fulfilled": ["w_small"],
                                "final_states": {"r1": "EXPIRED", "r2": "CONFIRMED", "w_big": "WAITLISTED", "w_small": "CONFIRMED"},
                                "remaining_stock": {"shoe": 0},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "cancel_refunds_user_quota_allowing_re_reserve",
                            "args": [
                                {"cap_item": 2},
                                {"cap_item": 1},
                                10,
                                [
                                    {"op": "RESERVE", "res_id": "r1", "user_id": "u1", "sku": "cap_item", "qty": 1, "ts": 0, "join_waitlist": False},
                                    {"op": "RESERVE", "res_id": "r2", "user_id": "u1", "sku": "cap_item", "qty": 1, "ts": 1, "join_waitlist": False},
                                    {"op": "CANCEL", "res_id": "r1", "ts": 2},
                                    {"op": "RESERVE", "res_id": "r3", "user_id": "u1", "sku": "cap_item", "qty": 1, "ts": 3, "join_waitlist": False},
                                ],
                            ],
                            "expected": {
                                "op_statuses": ["HELD", "CAP_EXCEEDED", "CANCELLED", "HELD"],
                                "auto_fulfilled": [],
                                "final_states": {"r1": "CANCELLED", "r3": "HELD"},
                                "remaining_stock": {"cap_item": 1},
                            },
                        },
                        {
                            "name": "multi_sku_simultaneous_expiry_promotes_alphabetically",
                            "args": [
                                {"b_sku": 1, "a_sku": 1},
                                {},
                                5,
                                [
                                    {"op": "RESERVE", "res_id": "hb", "user_id": "u1", "sku": "b_sku", "qty": 1, "ts": 0, "join_waitlist": False},
                                    {"op": "RESERVE", "res_id": "ha", "user_id": "u1", "sku": "a_sku", "qty": 1, "ts": 0, "join_waitlist": False},
                                    {"op": "RESERVE", "res_id": "wb", "user_id": "u2", "sku": "b_sku", "qty": 1, "ts": 1, "join_waitlist": True},
                                    {"op": "RESERVE", "res_id": "wa", "user_id": "u2", "sku": "a_sku", "qty": 1, "ts": 1, "join_waitlist": True},
                                    {"op": "RESERVE", "res_id": "late", "user_id": "u3", "sku": "a_sku", "qty": 1, "ts": 5, "join_waitlist": False},
                                ],
                            ],
                            "expected": {
                                "op_statuses": ["HELD", "HELD", "WAITLISTED", "WAITLISTED", "OUT_OF_STOCK"],
                                "auto_fulfilled": ["wa", "wb"],
                                "final_states": {"hb": "EXPIRED", "ha": "EXPIRED", "wb": "HELD", "wa": "HELD"},
                                "remaining_stock": {"b_sku": 0, "a_sku": 0},
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N * (R + W))", "space": "O(R + W + S)"},
                    "hint_ladder": [
                        "Track `used_quota[(user_id, sku)]` and update it on every hold, promotion, cancellation, and expiration.",
                        "Write a reusable `promote_waitlist(sku, now)` helper invoked after expiry sweeps (sorted SKU order), `CANCEL`, and `RESTOCK`.",
                        "Inside `promote_waitlist`, keep entries where `stock[sku] < entry.qty`, drop entries failing `user_caps` as `'DROPPED_CAP'`, and promote eligible ones with `expires_at = now + default_ttl`.",
                    ],
                    "hint_ladder_zh": [
                        "维护 `used_quota[(user_id, sku)]`，在预占、递补、取消与超时回收时同步增减。",
                        "封装 `promote_waitlist(sku, now)` 并在过期清理（按 SKU 排序）、`CANCEL` 和 `RESTOCK` 后立即调用。",
                        "递补扫描时：库存不够保留在队列原位；超限购则移出并标记 `DROPPED_CAP`；合格则扣库存、加额度并设为 `expires_at = now + default_ttl`。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # BACKEND EXTRA 6 (Senior): Distributed Trace Span Assembler & Critical Path Profiler
    # =========================================================================
    {
        "slug": "backend-distributed-trace-senior",
        "title": "Distributed Trace Span Assembler & Critical Path Profiler",
        "domain": "backend",
        "level": "senior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Distributed Trace Span Assembler & Critical Path Profiler",
            "title_zh": "分布式链路 Span 装配与关键路径耗时分析",
            "domain": "backend",
            "level": "senior",
            "template_type": "standard_60",
            "summary_en": "Reconstruct distributed trace trees with concurrent child self-time merging, compute exact Jaeger-style critical paths, and aggregate service-level P95/max latency bottlenecks.",
            "summary_zh": "实现分布式链路追踪 Span 树装配与并行子调用自身耗时（Self-Time）归因、精准的 Jaeger 风格关键路径分析，以及跨多条链路的服务级 P95/最大耗时瓶颈定位。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "OpenTelemetry Context Propagation & Tail-Based Sampling",
                    "topic_zh": "OpenTelemetry 上下文透传与尾部采样架构",
                    "prompt_en": "Your microservice platform produces 500,000 spans/sec across HTTP, gRPC, and Kafka consumers. Why does head-based 1% random sampling miss most rare P99 latency spikes, how does tail-based sampling solve this, and what architectural challenges arise in the OpenTelemetry Collector tier when buffering complete traces?",
                    "prompt_zh": "微服务集群每秒产生 50 万个 Span（横跨 HTTP、gRPC 与 Kafka）。为什么 1% 头部随机采样常漏掉罕见的 P99 慢请求与错误？尾部采样（Tail-Based Sampling）如何解决该问题，在 Collector 层按 `trace_id` 缓冲完整链路又会面临哪些分布式挑战？",
                    "key_points": [
                        "Propagate W3C `traceparent` headers across RPCs and message headers (`span_links` for async fan-in/batch consumers)",
                        "Head-based sampling decides at the root before latency or error status is known; tail-based sampling retains 100% of errors and high-latency traces plus a small baseline of healthy traces",
                        "Tail-based sampling requires a two-tier collector topology with consistent hashing by `trace_id` so all spans of a trace land on the same collector node",
                        "Collector memory sizing, trace-assembly wait windows (timeout vs late-arriving async spans), and backpressure dropping policies",
                    ],
                    "follow_ups": [
                        "What happens to trace continuity when a third-party queue or worker thread pool drops the `traceparent` context?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Clock Skew, Concurrent Fan-Out & Latency Attribution",
                    "topic_zh": "节点时钟漂移、并行扇出与延迟归因分析",
                    "prompt_en": "In a trace where `api-gateway` fans out 5 parallel RPCs to downstream microservices, why can summing raw span durations wildly overestimate service latency, how does NTP clock skew across hosts manifest as impossible parent-child timestamps, and why is critical-path analysis superior to raw duration ranking?",
                    "prompt_zh": "当 `api-gateway` 并发扇出 5 个下游 RPC 时，为什么简单叠加原始 Span 耗时会导致严重失真？跨主机 NTP 时钟漂移在链路树中会造成什么异常？为什么关键路径分析比直接按 Span 总耗时排序更有效？",
                    "key_points": [
                        "Total span duration double-counts downstream waiting; self-time (exclusive time minus merged child intervals) isolates local CPU/lock overhead",
                        "Concurrent fan-out means optimizing a fast parallel branch that finishes early yields zero improvement to end-to-end user latency",
                        "NTP clock skew can make a child's `start_ms` appear earlier than its parent's `start_ms` (or `end_ms` after parent's `end_ms`), requiring interval clamping or client/server midpoint adjustment",
                        "Critical path pinpoints the exact serial chain of work whose reduction directly decreases end-to-end request latency",
                    ],
                    "follow_ups": [
                        "If a parent span has 800ms of self-time with zero child spans inside a gap, what backend bottlenecks could explain it?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Trace Tree Assembly, Orphan Detection & Self-Time Attribution",
                    "title_zh": "Part 1：Span 树装配、孤儿检测与并行自身耗时计算",
                    "prompt_markdown_en": """### Background
Telemetry collectors receive flat, unordered lists of OpenTelemetry spans for a distributed trace. Spans may arrive out of order, reference dropped parent spans (orphans), or have concurrent overlapping children.

### Problem Statement
Write `analyze_trace_spans(spans)` (JS/TS: `analyzeTraceSpans(spans)`):
Each span in `spans` is a dict:
```json
{"span_id": "s1", "parent_id": null, "service": "gateway", "start_ms": 0, "end_ms": 100}
```
(`start_ms <= end_ms`; all `span_id`s are unique.)

Compute:
1. `"roots"`: sorted list of `span_id`s whose `parent_id` is `None` (`null`) or empty string `""`.
2. `"orphans"`: sorted list of `span_id`s whose `parent_id` is non-empty **and** does not match any `span_id` present in `spans`.
3. `"self_time_ms"`: dict `{span_id: int}` for **every** span in `spans`:
   - Take all **direct children** `C` of `S` (`C.parent_id == S.span_id`).
   - Clamp each child interval to `S`'s bounds to guard against clock skew: `[max(S.start_ms, C.start_ms), min(S.end_ms, C.end_ms)]` (discard if clamped start `>=` clamped end).
   - **Merge overlapping clamped child intervals** and sum their merged lengths to obtain `child_busy_ms`.
   - `self_time_ms[S] = (S.end_ms - S.start_ms) - child_busy_ms`.

### Constraints & Notes
- Because concurrent children can overlap in wall-clock time, naive subtraction `dur(S) - sum(dur(C))` is **incorrect** and could even go negative!
- If `spans` is empty, return `{"roots": [], "orphans": [], "self_time_ms": {}}`.

### Example
```text
spans = [
  {"span_id": "r",  "parent_id": null, "service": "api",  "start_ms": 0,  "end_ms": 100},
  {"span_id": "c1", "parent_id": "r",  "service": "auth", "start_ms": 10, "end_ms": 60},
  {"span_id": "c2", "parent_id": "r",  "service": "db",   "start_ms": 40, "end_ms": 80},
  {"span_id": "o1", "parent_id": "x9", "service": "log",  "start_ms": 20, "end_ms": 35}
]
Children of "r" merge to [10, 80] -> busy=70 -> self_time["r"] = 100 - 70 = 30.
Output:
  roots: ["r"]
  orphans: ["o1"]
  self_time_ms: {"r": 30, "c1": 50, "c2": 40, "o1": 15}
```""",
                    "prompt_markdown_zh": """### 背景
链路采集端收到的是乱序、扁平的 Span 列表，可能存在丢失父节点的孤儿 Span、时钟漂移越界以及并行重叠的子调用。

### 题目要求
实现 `analyze_trace_spans(spans)`（JS/TS 为 `analyzeTraceSpans`），计算并返回：
1. `"roots"`：`parent_id` 为 `None`/`null` 或空字符串的 `span_id`（升序排序）。
2. `"orphans"`：`parent_id` 非空但不存在于当前 `spans` 集合中的 `span_id`（升序排序）。
3. `"self_time_ms"`：每个 Span 的独占自身耗时 `{span_id: int}`：
   - 取出 `S` 的全部**直接子 Span** `C`（`C.parent_id == S.span_id`）；
   - 为防御时钟漂移，将每个子区间裁剪到 `[S.start_ms, S.end_ms]` 内（忽略空区间）；
   - 将所有裁剪后的直接子区间**做区间合并**并求总覆盖时长 `child_busy_ms`；
   - `self_time_ms[S] = (S.end_ms - S.start_ms) - child_busy_ms`。

注意：并行子调用存在时间重叠，不能直接用父耗时减去所有子耗时之和！""",
                    "glossary_en": {
                        "self-time (exclusive time)": "Wall-clock duration a span spent executing local work outside any active direct child spans.",
                        "orphan span": "A span whose `parent_id` is missing from the trace due to packet drop, sampling mismatch, or partial flush.",
                    },
                    "glossary_zh": {
                        "自身耗时 (Self-Time)": "Span 扣除所有直接子 Span 覆盖时间并集后的本地独占耗时。",
                        "孤儿 Span (Orphan Span)": "因丢失父节点或上下文断链导致找不到对应 `parent_id` 的 Span。",
                    },
                    "reading_traps": [
                        "Merge overlapping direct child intervals rather than summing raw child durations",
                        "Clamp child intervals to [parent.start_ms, parent.end_ms] to handle clock skew cleanly",
                        "Only merge DIRECT children of S (grandchildren are already accounted for under their own parent)",
                    ],
                    "entry_function": {
                        "python": "analyze_trace_spans",
                        "javascript": "analyzeTraceSpans",
                        "typescript": "analyzeTraceSpans",
                    },
                    "starter_code": {
                        "python": """def analyze_trace_spans(spans: list[dict]) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function analyzeTraceSpans(spans) {
  // Write your solution here
}
""",
                        "typescript": """function analyzeTraceSpans(spans: Array<Record<string, any>>): Record<string, any> {
  // Write your solution here
  return { roots: [], orphans: [], self_time_ms: {} };
}
""",
                    },
                    "reference_solution": {
                        "python": """def analyze_trace_spans(spans: list[dict]) -> dict:
    by_id: dict[str, dict] = {s["span_id"]: s for s in spans}
    children: dict[str, list[dict]] = {s["span_id"]: [] for s in spans}
    roots: list[str] = []
    orphans: list[str] = []

    for s in spans:
        sid = s["span_id"]
        pid = s.get("parent_id")
        if pid is None or pid == "":
            roots.append(sid)
        elif pid not in by_id:
            orphans.append(sid)
        else:
            children[pid].append(s)

    self_time_ms: dict[str, int] = {}
    for s in spans:
        sid = s["span_id"]
        ps, pe = s["start_ms"], s["end_ms"]
        intervals: list[tuple[int, int]] = []
        for c in children[sid]:
            cs = max(ps, c["start_ms"])
            ce = min(pe, c["end_ms"])
            if cs < ce:
                intervals.append((cs, ce))
        intervals.sort()
        busy = 0
        if intervals:
            cur_s, cur_e = intervals[0]
            for ns, ne in intervals[1:]:
                if ns <= cur_e:
                    if ne > cur_e:
                        cur_e = ne
                else:
                    busy += cur_e - cur_s
                    cur_s, cur_e = ns, ne
            busy += cur_e - cur_s
        self_time_ms[sid] = (pe - ps) - busy

    roots.sort()
    orphans.sort()
    return {"roots": roots, "orphans": orphans, "self_time_ms": self_time_ms}
""",
                        "javascript": """function analyzeTraceSpans(spans) {
  const byId = new Map();
  const children = new Map();
  for (const s of spans) {
    byId.set(s.span_id, s);
    children.set(s.span_id, []);
  }
  const roots = [];
  const orphans = [];

  for (const s of spans) {
    const pid = s.parent_id;
    if (pid === null || pid === undefined || pid === "") {
      roots.push(s.span_id);
    } else if (!byId.has(pid)) {
      orphans.push(s.span_id);
    } else {
      children.get(pid).push(s);
    }
  }

  const self_time_ms = {};
  for (const s of spans) {
    const ps = s.start_ms;
    const pe = s.end_ms;
    const intervals = [];
    for (const c of children.get(s.span_id)) {
      const cs = Math.max(ps, c.start_ms);
      const ce = Math.min(pe, c.end_ms);
      if (cs < ce) intervals.push([cs, ce]);
    }
    intervals.sort((a, b) => (a[0] !== b[0] ? a[0] - b[0] : a[1] - b[1]));
    let busy = 0;
    if (intervals.length > 0) {
      let [curS, curE] = intervals[0];
      for (let i = 1; i < intervals.length; i++) {
        const [ns, ne] = intervals[i];
        if (ns <= curE) {
          if (ne > curE) curE = ne;
        } else {
          busy += curE - curS;
          curS = ns;
          curE = ne;
        }
      }
      busy += curE - curS;
    }
    self_time_ms[s.span_id] = (pe - ps) - busy;
  }

  roots.sort();
  orphans.sort();
  return { roots, orphans, self_time_ms };
}
""",
                        "typescript": """function analyzeTraceSpans(spans: Array<Record<string, any>>): Record<string, any> {
  const byId = new Map<string, Record<string, any>>();
  const children = new Map<string, Array<Record<string, any>>>();
  for (const s of spans) {
    byId.set(s.span_id, s);
    children.set(s.span_id, []);
  }
  const roots: string[] = [];
  const orphans: string[] = [];

  for (const s of spans) {
    const pid: string | null | undefined = s.parent_id;
    if (pid === null || pid === undefined || pid === "") {
      roots.push(s.span_id);
    } else if (!byId.has(pid)) {
      orphans.push(s.span_id);
    } else {
      children.get(pid)!.push(s);
    }
  }

  const self_time_ms: Record<string, number> = {};
  for (const s of spans) {
    const ps: number = s.start_ms;
    const pe: number = s.end_ms;
    const intervals: Array<[number, number]> = [];
    for (const c of children.get(s.span_id)!) {
      const cs = Math.max(ps, c.start_ms);
      const ce = Math.min(pe, c.end_ms);
      if (cs < ce) intervals.push([cs, ce]);
    }
    intervals.sort((a, b) => (a[0] !== b[0] ? a[0] - b[0] : a[1] - b[1]));
    let busy = 0;
    if (intervals.length > 0) {
      let curS = intervals[0][0];
      let curE = intervals[0][1];
      for (let i = 1; i < intervals.length; i++) {
        const ns = intervals[i][0];
        const ne = intervals[i][1];
        if (ns <= curE) {
          if (ne > curE) curE = ne;
        } else {
          busy += curE - curS;
          curS = ns;
          curE = ne;
        }
      }
      busy += curE - curS;
    }
    self_time_ms[s.span_id] = (pe - ps) - busy;
  }

  roots.sort();
  orphans.sort();
  return { roots, orphans, self_time_ms };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "overlapping_children_merged_and_orphan_detected",
                            "args": [[
                                {"span_id": "r", "parent_id": None, "service": "api", "start_ms": 0, "end_ms": 100},
                                {"span_id": "c1", "parent_id": "r", "service": "auth", "start_ms": 10, "end_ms": 60},
                                {"span_id": "c2", "parent_id": "r", "service": "db", "start_ms": 40, "end_ms": 80},
                                {"span_id": "o1", "parent_id": "x9", "service": "log", "start_ms": 20, "end_ms": 35},
                            ]],
                            "expected": {
                                "roots": ["r"],
                                "orphans": ["o1"],
                                "self_time_ms": {"r": 30, "c1": 50, "c2": 40, "o1": 15},
                            },
                        },
                        {
                            "name": "clock_skew_child_clamped_to_parent_bounds",
                            "args": [[
                                {"span_id": "p", "parent_id": None, "service": "gw", "start_ms": 10, "end_ms": 50},
                                {"span_id": "c", "parent_id": "p", "service": "svc", "start_ms": 5, "end_ms": 60},
                            ]],
                            "expected": {
                                "roots": ["p"],
                                "orphans": [],
                                "self_time_ms": {"p": 0, "c": 55},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_trace",
                            "args": [[]],
                            "expected": {"roots": [], "orphans": [], "self_time_ms": {}},
                        },
                        {
                            "name": "nested_three_level_tree_only_subtracts_direct_children",
                            "args": [[
                                {"span_id": "g", "parent_id": "c", "service": "db", "start_ms": 20, "end_ms": 45},
                                {"span_id": "c", "parent_id": "r", "service": "order", "start_ms": 10, "end_ms": 60},
                                {"span_id": "r", "parent_id": None, "service": "web", "start_ms": 0, "end_ms": 100},
                            ]],
                            "expected": {
                                "roots": ["r"],
                                "orphans": [],
                                "self_time_ms": {"r": 50, "c": 25, "g": 25},
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "First index spans by `span_id` so you can classify roots (`parent_id` null/empty) vs orphans (`parent_id` not in map) in O(N).",
                        "For each span, collect its direct children's intervals clamped to `[parent.start_ms, parent.end_ms]`.",
                        "Sort and merge overlapping clamped intervals, then subtract the merged total from `parent.end_ms - parent.start_ms`.",
                    ],
                    "hint_ladder_zh": [
                        "先建立 `span_id -> span` 哈希表，遍历区分根节点（`parent_id` 为空）与孤儿节点（`parent_id` 不在表中）。",
                        "对每个节点收集全部直接子节点的区间，并裁剪到父节点 `[start_ms, end_ms]` 范围内。",
                        "对裁剪后的区间排序合并求并集长度，再用父节点总时长减去该并集长度。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Exact Critical Path Computation (Jaeger Backward Walk)",
                    "title_zh": "Part 2：分布式链路精准关键路径计算",
                    "prompt_markdown_en": """### Background
When a parent span launches multiple concurrent child RPCs, only the blocking chain of spans actually determines end-to-end latency. Jaeger and OpenTelemetry use a **recursive backward-walk critical path algorithm** to attribute every millisecond of root latency to the exact blocking spans.

### Problem Statement
Write `compute_critical_path(spans)` (JS/TS: `computeCriticalPath(spans)`) for a valid single-root trace tree where every span has `start_ms < end_ms` and every child fits inside its parent (`P.start_ms <= C.start_ms < C.end_ms <= P.end_ms`).

Exact recursive critical-path algorithm starting at the root span `R`:
1. Given a span `P` on the critical path, find its **critical direct children** by walking backward from `cursor = P.end_ms`:
   - Repeatedly select an unselected direct child `C` of `P` satisfying `C.end_ms <= cursor` that **maximizes `C.end_ms`**;
   - Tie-break by **longest duration** (`C.end_ms - C.start_ms` largest), then **lexicographically smallest `span_id`**.
   - Add `C` to `P`'s critical children, set `cursor = C.start_ms`, and repeat until no direct child satisfies `C.end_ms <= cursor`.
   - Reverse the selected critical children so they are in chronological (`start_ms` ascending) order.
2. Compute `P`'s **critical exclusive time**:
   `critical_time_by_span[P] = (P.end_ms - P.start_ms) - sum(C.end_ms - C.start_ms for C in critical_children(P))`.
3. Recursively visit each `C` in `critical_children(P)` in chronological order (DFS pre-order).

Return:
```json
{
  "critical_spans": ["<span_ids in DFS pre-order>"],
  "critical_time_by_span": {"<span_id>": int},
  "total_duration_ms": int
}
```
- Notice the conservation invariant: `sum(critical_time_by_span.values()) == total_duration_ms == root.end_ms - root.start_ms`!
- If `spans` is empty, return `{"critical_spans": [], "critical_time_by_span": {}, "total_duration_ms": 0}`.

### Example
```text
Root R [0, 100] has 3 children:
- A [10, 40] (sequential before B)
- B [40, 90] (last-finishing child)
- F [50, 70] (ran in parallel inside B — NOT on critical path!)
Backward walk on R from cursor=100:
  1. Pick B [40, 90] -> cursor=40 (F is skipped since F.end_ms=70 > 40)
  2. Pick A [10, 40] -> cursor=10 -> done!
Critical children of R in chronological order: [A, B].
R critical time = 100 - (30 + 50) = 20; A = 30; B = 50 (total = 100).
Output:
  critical_spans: ["R", "A", "B"]
  critical_time_by_span: {"R": 20, "A": 30, "B": 50}
  total_duration_ms: 100
```""",
                    "prompt_markdown_zh": """### 背景
当父 Span 并行发起多个下游 RPC 时，只有阻塞链条上的 Span 真正决定了端到端耗时。Jaeger / OpenTelemetry 采用经典的**逆向回溯关键路径算法**将端到端每一毫秒准确归因到关键 Span。

### 题目要求
实现 `compute_critical_path(spans)`（JS/TS 为 `computeCriticalPath`），输入为合法的单根链路树（每个 Span 满足 `start_ms < end_ms` 且子区间包含于父区间内）。

从根节点 `R` 开始递归计算：
1. 对关键路径上的节点 `P`，从 `cursor = P.end_ms` 开始**向前（逆向）回溯**挑选直接子节点：
   - 每次从未选过的直接子节点中找出满足 `C.end_ms <= cursor` 且 **`C.end_ms` 最大**者；
   - 若 `end_ms` 并列，优先选**耗时最长**（`end_ms - start_ms` 最大）者；再并列按 `span_id` 字典序最小；
   - 选中后将 `cursor` 更新为 `C.start_ms` 并重复，直到无满足条件的子节点；
   - 将选出的关键子节点反转恢复为时间升序。
2. 计算 `P` 的关键路径独占耗时：`critical_time_by_span[P] = (P.end_ms - P.start_ms) - sum(选中关键子节点时长)`。
3. 按时间升序递归遍历每个选中的关键子节点（DFS 前序输出 `critical_spans`）。

返回 `{"critical_spans": [...], "critical_time_by_span": {...}, "total_duration_ms": root_dur}`（满足所有关键耗时之和等于 `total_duration_ms`；空输入返回空结构与 `0`）。""",
                    "glossary_en": {
                        "critical path": "The non-overlapping blocking sequence of spans whose combined work directly determines total end-to-end trace latency.",
                        "backward walk": "Traversing children from parent `end_ms` backward to `start_ms`, picking the latest-finishing non-overlapping predecessor at each step.",
                    },
                    "glossary_zh": {
                        "关键路径 (Critical Path)": "决定整条链路端到端总延迟的非重叠阻塞调用链。",
                        "逆向回溯 (Backward Walk)": "从父节点结束时间反向查找最晚结束且不重叠的前驱子节点的经典算法。",
                    },
                    "reading_traps": [
                        "Reverse the backward-collected critical children back to chronological order before DFS recursion so critical_spans is in pre-order",
                        "Overlapping parallel children that finish earlier than the last-finishing child (e.g. [50, 70] inside [40, 90]) must NOT be selected",
                        "Sum of critical_time_by_span values must equal root.end_ms - root.start_ms",
                    ],
                    "entry_function": {
                        "python": "compute_critical_path",
                        "javascript": "computeCriticalPath",
                        "typescript": "computeCriticalPath",
                    },
                    "starter_code": {
                        "python": """def compute_critical_path(spans: list[dict]) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function computeCriticalPath(spans) {
  // Write your solution here
}
""",
                        "typescript": """function computeCriticalPath(spans: Array<Record<string, any>>): Record<string, any> {
  // Write your solution here
  return { critical_spans: [], critical_time_by_span: {}, total_duration_ms: 0 };
}
""",
                    },
                    "reference_solution": {
                        "python": """def compute_critical_path(spans: list[dict]) -> dict:
    if not spans:
        return {"critical_spans": [], "critical_time_by_span": {}, "total_duration_ms": 0}

    children: dict[str, list[dict]] = {s["span_id"]: [] for s in spans}
    root = None
    for s in spans:
        pid = s.get("parent_id")
        if pid is None or pid == "":
            root = s
        else:
            children[pid].append(s)

    if root is None:
        return {"critical_spans": [], "critical_time_by_span": {}, "total_duration_ms": 0}

    critical_spans: list[str] = []
    critical_time_by_span: dict[str, int] = {}

    def dfs(node: dict) -> None:
        sid = node["span_id"]
        critical_spans.append(sid)
        kids = children[sid]
        cursor = node["end_ms"]
        used: set[str] = set()
        selected: list[dict] = []

        while True:
            best = None
            for c in kids:
                cid = c["span_id"]
                if cid in used or c["end_ms"] > cursor:
                    continue
                if best is None:
                    best = c
                else:
                    c_key = (c["end_ms"], c["end_ms"] - c["start_ms"])
                    b_key = (best["end_ms"], best["end_ms"] - best["start_ms"])
                    if c_key > b_key or (c_key == b_key and cid < best["span_id"]):
                        best = c
            if best is None:
                break
            selected.append(best)
            used.add(best["span_id"])
            cursor = best["start_ms"]

        selected.reverse()
        child_sum = sum(c["end_ms"] - c["start_ms"] for c in selected)
        critical_time_by_span[sid] = (node["end_ms"] - node["start_ms"]) - child_sum
        for c in selected:
            dfs(c)

    dfs(root)
    return {
        "critical_spans": critical_spans,
        "critical_time_by_span": critical_time_by_span,
        "total_duration_ms": root["end_ms"] - root["start_ms"],
    }
""",
                        "javascript": """function computeCriticalPath(spans) {
  if (!spans.length) {
    return { critical_spans: [], critical_time_by_span: {}, total_duration_ms: 0 };
  }
  const children = new Map();
  for (const s of spans) children.set(s.span_id, []);
  let root = null;
  for (const s of spans) {
    if (s.parent_id === null || s.parent_id === undefined || s.parent_id === "") {
      root = s;
    } else {
      children.get(s.parent_id).push(s);
    }
  }
  if (!root) {
    return { critical_spans: [], critical_time_by_span: {}, total_duration_ms: 0 };
  }

  const critical_spans = [];
  const critical_time_by_span = {};

  function dfs(node) {
    const sid = node.span_id;
    critical_spans.push(sid);
    const kids = children.get(sid);
    let cursor = node.end_ms;
    const used = new Set();
    const selected = [];

    while (true) {
      let best = null;
      for (const c of kids) {
        if (used.has(c.span_id) || c.end_ms > cursor) continue;
        if (!best) {
          best = c;
        } else {
          const cDur = c.end_ms - c.start_ms;
          const bDur = best.end_ms - best.start_ms;
          if (
            c.end_ms > best.end_ms ||
            (c.end_ms === best.end_ms && cDur > bDur) ||
            (c.end_ms === best.end_ms && cDur === bDur && c.span_id < best.span_id)
          ) {
            best = c;
          }
        }
      }
      if (!best) break;
      selected.push(best);
      used.add(best.span_id);
      cursor = best.start_ms;
    }

    selected.reverse();
    let childSum = 0;
    for (const c of selected) childSum += c.end_ms - c.start_ms;
    critical_time_by_span[sid] = (node.end_ms - node.start_ms) - childSum;
    for (const c of selected) dfs(c);
  }

  dfs(root);
  return {
    critical_spans,
    critical_time_by_span,
    total_duration_ms: root.end_ms - root.start_ms,
  };
}
""",
                        "typescript": """function computeCriticalPath(spans: Array<Record<string, any>>): Record<string, any> {
  if (!spans.length) {
    return { critical_spans: [], critical_time_by_span: {}, total_duration_ms: 0 };
  }
  const children = new Map<string, Array<Record<string, any>>>();
  for (const s of spans) children.set(s.span_id, []);
  let root: Record<string, any> | null = null;
  for (const s of spans) {
    if (s.parent_id === null || s.parent_id === undefined || s.parent_id === "") {
      root = s;
    } else {
      children.get(s.parent_id)!.push(s);
    }
  }
  if (!root) {
    return { critical_spans: [], critical_time_by_span: {}, total_duration_ms: 0 };
  }

  const critical_spans: string[] = [];
  const critical_time_by_span: Record<string, number> = {};

  function dfs(node: Record<string, any>): void {
    const sid: string = node.span_id;
    critical_spans.push(sid);
    const kids = children.get(sid)!;
    let cursor: number = node.end_ms;
    const used = new Set<string>();
    const selected: Array<Record<string, any>> = [];

    while (true) {
      let best: Record<string, any> | null = null;
      for (const c of kids) {
        if (used.has(c.span_id) || c.end_ms > cursor) continue;
        if (!best) {
          best = c;
        } else {
          const cDur = c.end_ms - c.start_ms;
          const bDur = best.end_ms - best.start_ms;
          if (
            c.end_ms > best.end_ms ||
            (c.end_ms === best.end_ms && cDur > bDur) ||
            (c.end_ms === best.end_ms && cDur === bDur && c.span_id < best.span_id)
          ) {
            best = c;
          }
        }
      }
      if (!best) break;
      selected.push(best);
      used.add(best.span_id);
      cursor = best.start_ms;
    }

    selected.reverse();
    let childSum = 0;
    for (const c of selected) childSum += c.end_ms - c.start_ms;
    critical_time_by_span[sid] = (node.end_ms - node.start_ms) - childSum;
    for (const c of selected) dfs(c);
  }

  dfs(root);
  return {
    critical_spans,
    critical_time_by_span,
    total_duration_ms: root.end_ms - root.start_ms,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "sequential_plus_parallel_nested_child_filtered",
                            "args": [[
                                {"span_id": "R", "parent_id": None, "service": "gw", "start_ms": 0, "end_ms": 100},
                                {"span_id": "A", "parent_id": "R", "service": "auth", "start_ms": 10, "end_ms": 40},
                                {"span_id": "B", "parent_id": "R", "service": "order", "start_ms": 40, "end_ms": 90},
                                {"span_id": "F", "parent_id": "R", "service": "cache", "start_ms": 50, "end_ms": 70},
                            ]],
                            "expected": {
                                "critical_spans": ["R", "A", "B"],
                                "critical_time_by_span": {"R": 20, "A": 30, "B": 50},
                                "total_duration_ms": 100,
                            },
                        },
                        {
                            "name": "multi_level_fanout_critical_recursion",
                            "args": [[
                                {"span_id": "root", "parent_id": None, "service": "gw", "start_ms": 0, "end_ms": 200},
                                {"span_id": "fast", "parent_id": "root", "service": "rec", "start_ms": 10, "end_ms": 80},
                                {"span_id": "slow", "parent_id": "root", "service": "pay", "start_ms": 20, "end_ms": 190},
                                {"span_id": "db1", "parent_id": "slow", "service": "db", "start_ms": 30, "end_ms": 70},
                                {"span_id": "db2", "parent_id": "slow", "service": "db", "start_ms": 80, "end_ms": 180},
                                {"span_id": "log", "parent_id": "slow", "service": "log", "start_ms": 90, "end_ms": 120},
                            ]],
                            "expected": {
                                "critical_spans": ["root", "slow", "db1", "db2"],
                                "critical_time_by_span": {"root": 30, "slow": 30, "db1": 40, "db2": 100},
                                "total_duration_ms": 200,
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "tiebreak_same_end_ms_prefers_longer_duration_then_id",
                            "args": [[
                                {"span_id": "r", "parent_id": None, "service": "gw", "start_ms": 0, "end_ms": 100},
                                {"span_id": "s_short", "parent_id": "r", "service": "s1", "start_ms": 60, "end_ms": 90},
                                {"span_id": "b_long", "parent_id": "r", "service": "s2", "start_ms": 30, "end_ms": 90},
                                {"span_id": "a_long", "parent_id": "r", "service": "s3", "start_ms": 30, "end_ms": 90},
                            ]],
                            "expected": {
                                "critical_spans": ["r", "a_long"],
                                "critical_time_by_span": {"r": 40, "a_long": 60},
                                "total_duration_ms": 100,
                            },
                        },
                        {
                            "name": "empty_spans",
                            "args": [[]],
                            "expected": {
                                "critical_spans": [],
                                "critical_time_by_span": {},
                                "total_duration_ms": 0,
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N * D_max) (or O(N log N) sorting children)", "space": "O(N)"},
                    "hint_ladder": [
                        "Build an adjacency list `parent_id -> direct children` and locate the root (`parent_id is None`).",
                        "At each node, loop backward from `cursor = node.end_ms`, picking the child with `end_ms <= cursor` that maximizes `(end_ms, duration)` and breaks ties by smallest `span_id`.",
                        "Reverse the selected children to chronological order, compute `node_dur - sum(selected_child_durs)`, and recurse.",
                    ],
                    "hint_ladder_zh": [
                        "先构造父子邻接表并找到根节点。",
                        "在每个节点从 `cursor = node.end_ms` 逆向迭代，筛选 `end_ms <= cursor` 中 `(end_ms, duration)` 最大且 `span_id` 最小的子节点。",
                        "将选出的关键子节点反转回时间升序，计算父节点独占关键耗时后依次递归。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Service P95/Max Profiler & Slow-Trace Bottleneck Attribution",
                    "title_zh": "Part 3：服务级 P95/最大耗时统计与慢链路瓶颈归因",
                    "prompt_markdown_en": """### Background
SRE dashboards aggregate thousands of distributed traces to pinpoint which services exhibit high tail self-time latency (P95 / max) and which specific service dominates each slow trace.

### Problem Statement
Write `profile_service_bottlenecks(traces, slow_threshold_ms)` (JS/TS: `profileServiceBottlenecks(traces, slowThresholdMs)`):
- `traces`: dict `{trace_id: list_of_spans}` where each trace is a valid non-empty single-root trace (`parent_id is None` for its unique root).
- `slow_threshold_ms`: integer threshold.

Rules:
1. **Per-span self-time**: For every trace, compute each span's `self_time_ms` using Part 1's exact formula (clamped & merged direct-child intervals subtracted from `span.end_ms - span.start_ms`).
2. **Global service stats** (across **ALL** traces in `traces`):
   - Group all spans' `self_time_ms` by `service`.
   - For each service with `n >= 1` sorted ascending values `v[0 .. n-1]`:
     - **Exact integer nearest-rank P95 index**: `idx = ((95 * n + 99) // 100) - 1` (0-based `ceil(0.95 * n) - 1`).
     - Record `{"span_count": n, "p95_self_ms": v[idx], "max_self_ms": v[-1]}`.
3. **Slow-trace identification & bottleneck attribution**:
   - A trace is **slow** if its root span duration `root.end_ms - root.start_ms >= slow_threshold_ms`.
   - For each slow trace, sum `self_time_ms` per `service` across all spans belonging to that trace.
   - Its `bottleneck_service` is the service with the **largest summed self-time in that trace** (tie-break: lexicographically smallest `service` name).
   - Emit `{"trace_id": trace_id, "root_span_id": root["span_id"], "duration_ms": root_duration, "bottleneck_service": bottleneck}`.
   - Sort `"slow_traces"` by **descending `duration_ms`**, then **ascending `trace_id`**.

Return:
```json
{
  "service_stats": {
    "<service>": {"span_count": int, "p95_self_ms": int, "max_self_ms": int}
  },
  "slow_traces": [
    {"trace_id": "...", "root_span_id": "...", "duration_ms": int, "bottleneck_service": "..."}
  ]
}
```

### Example
```text
t1: root(api, 0..200) -> child1(db, 10..150), child2(db, 150..190)
  self_time: api=20, db=140, db=40 -> trace totals: db=180, api=20 -> bottleneck="db" (dur=200)
t2: root(api, 0..50) -> child(cache, 10..20)
  self_time: api=40, cache=10 (dur=50 < threshold 100 -> not slow)
Output (threshold=100):
  service_stats:
    api:   vals=[20, 40] -> n=2, idx=1 -> p95=40, max=40
    db:    vals=[40, 140] -> n=2, idx=1 -> p95=140, max=140
    cache: vals=[10] -> n=1, idx=0 -> p95=10, max=10
  slow_traces: [{"trace_id": "t1", "root_span_id": "r1", "duration_ms": 200, "bottleneck_service": "db"}]
```""",
                    "prompt_markdown_zh": """### 背景
可观测性大盘需要汇总多条分布式链路，计算每个微服务的自身耗时 P95 与最大值，并自动定位每条慢链路的根 Span 与头号瓶颈服务。

### 题目要求
实现 `profile_service_bottlenecks(traces, slow_threshold_ms)`（JS/TS 为 `profileServiceBottlenecks`）：
- `traces`：`{trace_id: list_of_spans}`，每条链路均非空且有唯一根节点（`parent_id` 为空）。
- 计算每条链路中所有 Span 的 `self_time_ms`（沿用 Part 1 裁剪合并直接子区间的公式）。
- **全局服务统计 `service_stats`**（统计**全部链路**的所有 Span）：
  - 按 `service` 收集升序排列的 `self_time_ms` 列表 `v[0 .. n-1]`；
  - 使用整数最近秩公式：`idx = ((95 * n + 99) // 100) - 1`，输出 `{"span_count": n, "p95_self_ms": v[idx], "max_self_ms": v[-1]}`。
- **慢链路识别 `slow_traces`**：
  - 根 Span 耗时 `>= slow_threshold_ms` 即判定为慢链路；
  - 累加该链路内各服务的 `self_time_ms` 总和，取总和最大者为 `bottleneck_service`（并列时取服务名字典序最小）；
  - 按 `duration_ms` 降序、`trace_id` 升序返回 `{"trace_id", "root_span_id", "duration_ms", "bottleneck_service"}` 列表。""",
                    "glossary_en": {
                        "nearest-rank P95": "The smallest value at 1-based rank ceil(0.95 * N), avoiding floating-point interpolation ambiguity.",
                        "bottleneck attribution": "Identifying which service accumulated the greatest exclusive self-time within a slow trace.",
                    },
                    "glossary_zh": {
                        "最近秩 P95 (Nearest-Rank P95)": "取排序后第 ceil(0.95 * N) 个元素，全整数运算无插值误差。",
                        "瓶颈服务归因": "统计单条慢链路中各服务的自身耗时总和，定位贡献最大的核心瓶颈服务。",
                    },
                    "reading_traps": [
                        "service_stats aggregates self_time_ms across ALL traces, not only slow traces",
                        "A service may have multiple spans inside one trace: sum all of that service's self_time_ms when picking a trace's bottleneck_service",
                        "Use the exact integer formula ((95 * n + 99) // 100) - 1 for P95 index",
                    ],
                    "entry_function": {
                        "python": "profile_service_bottlenecks",
                        "javascript": "profileServiceBottlenecks",
                        "typescript": "profileServiceBottlenecks",
                    },
                    "starter_code": {
                        "python": """def profile_service_bottlenecks(
    traces: dict[str, list[dict]], slow_threshold_ms: int
) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function profileServiceBottlenecks(traces, slowThresholdMs) {
  // Write your solution here
}
""",
                        "typescript": """function profileServiceBottlenecks(
  traces: Record<string, Array<Record<string, any>>>,
  slowThresholdMs: number
): Record<string, any> {
  // Write your solution here
  return { service_stats: {}, slow_traces: [] };
}
""",
                    },
                    "reference_solution": {
                        "python": """def profile_service_bottlenecks(
    traces: dict[str, list[dict]], slow_threshold_ms: int
) -> dict:
    service_samples: dict[str, list[int]] = {}
    slow_traces: list[dict] = []

    for tid, spans in traces.items():
        if not spans:
            continue
        children: dict[str, list[dict]] = {s["span_id"]: [] for s in spans}
        root = None
        for s in spans:
            pid = s.get("parent_id")
            if pid is None or pid == "":
                root = s
            elif pid in children:
                children[pid].append(s)

        trace_svc_self: dict[str, int] = {}
        for s in spans:
            ps, pe = s["start_ms"], s["end_ms"]
            intervals: list[tuple[int, int]] = []
            for c in children[s["span_id"]]:
                cs = max(ps, c["start_ms"])
                ce = min(pe, c["end_ms"])
                if cs < ce:
                    intervals.append((cs, ce))
            intervals.sort()
            busy = 0
            if intervals:
                cur_s, cur_e = intervals[0]
                for ns, ne in intervals[1:]:
                    if ns <= cur_e:
                        if ne > cur_e:
                            cur_e = ne
                    else:
                        busy += cur_e - cur_s
                        cur_s, cur_e = ns, ne
                busy += cur_e - cur_s
            st = (pe - ps) - busy
            svc = s["service"]
            service_samples.setdefault(svc, []).append(st)
            trace_svc_self[svc] = trace_svc_self.get(svc, 0) + st

        if root is not None:
            dur = root["end_ms"] - root["start_ms"]
            if dur >= slow_threshold_ms:
                bottleneck = min(
                    trace_svc_self.keys(),
                    key=lambda svc: (-trace_svc_self[svc], svc),
                )
                slow_traces.append(
                    {
                        "trace_id": tid,
                        "root_span_id": root["span_id"],
                        "duration_ms": dur,
                        "bottleneck_service": bottleneck,
                    }
                )

    service_stats: dict[str, dict[str, int]] = {}
    for svc, vals in service_samples.items():
        vals.sort()
        n = len(vals)
        p95_idx = ((95 * n + 99) // 100) - 1
        service_stats[svc] = {
            "span_count": n,
            "p95_self_ms": vals[p95_idx],
            "max_self_ms": vals[-1],
        }

    slow_traces.sort(key=lambda item: (-item["duration_ms"], item["trace_id"]))
    return {"service_stats": service_stats, "slow_traces": slow_traces}
""",
                        "javascript": """function profileServiceBottlenecks(traces, slowThresholdMs) {
  const serviceSamples = new Map();
  const slow_traces = [];

  for (const [tid, spans] of Object.entries(traces)) {
    if (!spans || spans.length === 0) continue;
    const children = new Map();
    for (const s of spans) children.set(s.span_id, []);
    let root = null;
    for (const s of spans) {
      const pid = s.parent_id;
      if (pid === null || pid === undefined || pid === "") {
        root = s;
      } else if (children.has(pid)) {
        children.get(pid).push(s);
      }
    }

    const traceSvcSelf = new Map();
    for (const s of spans) {
      const ps = s.start_ms;
      const pe = s.end_ms;
      const intervals = [];
      for (const c of children.get(s.span_id)) {
        const cs = Math.max(ps, c.start_ms);
        const ce = Math.min(pe, c.end_ms);
        if (cs < ce) intervals.push([cs, ce]);
      }
      intervals.sort((a, b) => (a[0] !== b[0] ? a[0] - b[0] : a[1] - b[1]));
      let busy = 0;
      if (intervals.length > 0) {
        let [curS, curE] = intervals[0];
        for (let i = 1; i < intervals.length; i++) {
          const [ns, ne] = intervals[i];
          if (ns <= curE) {
            if (ne > curE) curE = ne;
          } else {
            busy += curE - curS;
            curS = ns;
            curE = ne;
          }
        }
        busy += curE - curS;
      }
      const st = (pe - ps) - busy;
      const svc = s.service;
      if (!serviceSamples.has(svc)) serviceSamples.set(svc, []);
      serviceSamples.get(svc).push(st);
      traceSvcSelf.set(svc, (traceSvcSelf.get(svc) || 0) + st);
    }

    if (root) {
      const dur = root.end_ms - root.start_ms;
      if (dur >= slowThresholdMs) {
        let bottleneck = null;
        let bestVal = -1;
        for (const [svc, total] of Array.from(traceSvcSelf.entries())) {
          if (bottleneck === null || total > bestVal || (total === bestVal && svc < bottleneck)) {
            bottleneck = svc;
            bestVal = total;
          }
        }
        slow_traces.push({
          trace_id: tid,
          root_span_id: root.span_id,
          duration_ms: dur,
          bottleneck_service: bottleneck,
        });
      }
    }
  }

  const service_stats = {};
  for (const [svc, vals] of Array.from(serviceSamples.entries())) {
    vals.sort((a, b) => a - b);
    const n = vals.length;
    const p95Idx = Math.floor((95 * n + 99) / 100) - 1;
    service_stats[svc] = {
      span_count: n,
      p95_self_ms: vals[p95Idx],
      max_self_ms: vals[n - 1],
    };
  }

  slow_traces.sort((a, b) => {
    if (a.duration_ms !== b.duration_ms) return b.duration_ms - a.duration_ms;
    return a.trace_id < b.trace_id ? -1 : a.trace_id > b.trace_id ? 1 : 0;
  });

  return { service_stats, slow_traces };
}
""",
                        "typescript": """function profileServiceBottlenecks(
  traces: Record<string, Array<Record<string, any>>>,
  slowThresholdMs: number
): Record<string, any> {
  const serviceSamples = new Map<string, number[]>();
  const slow_traces: Array<Record<string, any>> = [];

  for (const [tid, spans] of Object.entries(traces)) {
    if (!spans || spans.length === 0) continue;
    const children = new Map<string, Array<Record<string, any>>>();
    for (const s of spans) children.set(s.span_id, []);
    let root: Record<string, any> | null = null;
    for (const s of spans) {
      const pid: string | null | undefined = s.parent_id;
      if (pid === null || pid === undefined || pid === "") {
        root = s;
      } else if (children.has(pid)) {
        children.get(pid)!.push(s);
      }
    }

    const traceSvcSelf = new Map<string, number>();
    for (const s of spans) {
      const ps: number = s.start_ms;
      const pe: number = s.end_ms;
      const intervals: Array<[number, number]> = [];
      for (const c of children.get(s.span_id)!) {
        const cs = Math.max(ps, c.start_ms);
        const ce = Math.min(pe, c.end_ms);
        if (cs < ce) intervals.push([cs, ce]);
      }
      intervals.sort((a, b) => (a[0] !== b[0] ? a[0] - b[0] : a[1] - b[1]));
      let busy = 0;
      if (intervals.length > 0) {
        let curS = intervals[0][0];
        let curE = intervals[0][1];
        for (let i = 1; i < intervals.length; i++) {
          const ns = intervals[i][0];
          const ne = intervals[i][1];
          if (ns <= curE) {
            if (ne > curE) curE = ne;
          } else {
            busy += curE - curS;
            curS = ns;
            curE = ne;
          }
        }
        busy += curE - curS;
      }
      const st = (pe - ps) - busy;
      const svc: string = s.service;
      if (!serviceSamples.has(svc)) serviceSamples.set(svc, []);
      serviceSamples.get(svc)!.push(st);
      traceSvcSelf.set(svc, (traceSvcSelf.get(svc) || 0) + st);
    }

    if (root) {
      const dur: number = root.end_ms - root.start_ms;
      if (dur >= slowThresholdMs) {
        let bottleneck = "";
        let bestVal = -1;
        for (const [svc, total] of Array.from(traceSvcSelf.entries())) {
          if (bestVal === -1 || total > bestVal || (total === bestVal && svc < bottleneck)) {
            bottleneck = svc;
            bestVal = total;
          }
        }
        slow_traces.push({
          trace_id: tid,
          root_span_id: root.span_id,
          duration_ms: dur,
          bottleneck_service: bottleneck,
        });
      }
    }
  }

  const service_stats: Record<string, Record<string, number>> = {};
  for (const [svc, vals] of Array.from(serviceSamples.entries())) {
    vals.sort((a, b) => a - b);
    const n = vals.length;
    const p95Idx = Math.floor((95 * n + 99) / 100) - 1;
    service_stats[svc] = {
      span_count: n,
      p95_self_ms: vals[p95Idx],
      max_self_ms: vals[n - 1],
    };
  }

  slow_traces.sort((a, b) => {
    if (a.duration_ms !== b.duration_ms) return b.duration_ms - a.duration_ms;
    return a.trace_id < b.trace_id ? -1 : a.trace_id > b.trace_id ? 1 : 0;
  });

  return { service_stats, slow_traces };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "slow_trace_bottleneck_and_service_stats",
                            "args": [
                                {
                                    "t1": [
                                        {"span_id": "r1", "parent_id": None, "service": "api", "start_ms": 0, "end_ms": 200},
                                        {"span_id": "d1", "parent_id": "r1", "service": "db", "start_ms": 10, "end_ms": 150},
                                        {"span_id": "d2", "parent_id": "r1", "service": "db", "start_ms": 150, "end_ms": 190},
                                    ],
                                    "t2": [
                                        {"span_id": "r2", "parent_id": None, "service": "api", "start_ms": 0, "end_ms": 50},
                                        {"span_id": "c1", "parent_id": "r2", "service": "cache", "start_ms": 10, "end_ms": 20},
                                    ],
                                },
                                100,
                            ],
                            "expected": {
                                "service_stats": {
                                    "api": {"span_count": 2, "p95_self_ms": 40, "max_self_ms": 40},
                                    "db": {"span_count": 2, "p95_self_ms": 140, "max_self_ms": 140},
                                    "cache": {"span_count": 1, "p95_self_ms": 10, "max_self_ms": 10},
                                },
                                "slow_traces": [
                                    {"trace_id": "t1", "root_span_id": "r1", "duration_ms": 200, "bottleneck_service": "db"}
                                ],
                            },
                        },
                        {
                            "name": "p95_differs_from_max_with_20_samples",
                            "args": [
                                {
                                    f"t{i:02d}": [
                                        {"span_id": f"r{i}", "parent_id": None, "service": "svc", "start_ms": 0, "end_ms": i * 10}
                                    ]
                                    for i in range(1, 21)
                                },
                                190,
                            ],
                            "expected": {
                                "service_stats": {
                                    "svc": {"span_count": 20, "p95_self_ms": 190, "max_self_ms": 200},
                                },
                                "slow_traces": [
                                    {"trace_id": "t20", "root_span_id": "r20", "duration_ms": 200, "bottleneck_service": "svc"},
                                    {"trace_id": "t19", "root_span_id": "r19", "duration_ms": 190, "bottleneck_service": "svc"},
                                ],
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "bottleneck_tiebreak_and_slow_trace_tiebreak",
                            "args": [
                                {
                                    "tb": [
                                        {"span_id": "rb", "parent_id": None, "service": "z_svc", "start_ms": 0, "end_ms": 100},
                                        {"span_id": "cb", "parent_id": "rb", "service": "a_svc", "start_ms": 0, "end_ms": 50},
                                    ],
                                    "ta": [
                                        {"span_id": "ra", "parent_id": None, "service": "z_svc", "start_ms": 0, "end_ms": 100},
                                        {"span_id": "ca", "parent_id": "ra", "service": "a_svc", "start_ms": 0, "end_ms": 50},
                                    ],
                                },
                                100,
                            ],
                            "expected": {
                                "service_stats": {
                                    "z_svc": {"span_count": 2, "p95_self_ms": 50, "max_self_ms": 50},
                                    "a_svc": {"span_count": 2, "p95_self_ms": 50, "max_self_ms": 50},
                                },
                                "slow_traces": [
                                    {"trace_id": "ta", "root_span_id": "ra", "duration_ms": 100, "bottleneck_service": "a_svc"},
                                    {"trace_id": "tb", "root_span_id": "rb", "duration_ms": 100, "bottleneck_service": "a_svc"},
                                ],
                            },
                        },
                        {
                            "name": "empty_traces_dict",
                            "args": [{}, 50],
                            "expected": {"service_stats": {}, "slow_traces": []},
                        },
                    ],
                    "expected_complexity": {"time": "O(S log S + T log T)", "space": "O(S)"},
                    "hint_ladder": [
                        "Reuse Part 1's clamped+merged child interval self-time calculation inside a loop over `traces.items()`.",
                        "Accumulate each span's self-time into both a global `service_samples[svc]` list and a per-trace `trace_svc_self[svc]` sum.",
                        "Sort each service's sample list to index P95 at `((95 * n + 99) // 100) - 1`, and sort `slow_traces` by `(-duration_ms, trace_id)`.",
                    ],
                    "hint_ladder_zh": [
                        "遍历 `traces` 复用 Part 1 的裁剪合并区间逻辑，算出每个 Span 的 `self_time_ms`。",
                        "同时写入全局 `service_samples[svc]` 列表与单条链路内的 `trace_svc_self[svc]` 累加和。",
                        "排序后用 `((95 * n + 99) // 100) - 1` 取 P95，并将慢链路按 `(-duration_ms, trace_id)` 排序。",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # BACKEND EXTRA 7 (Senior): Write-Ahead Log Compaction & Point-in-Time KV Recovery
    # =========================================================================
    {
        "slug": "backend-log-compaction-senior",
        "title": "Write-Ahead Log Compaction & Point-in-Time KV Recovery",
        "domain": "backend",
        "level": "senior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Write-Ahead Log Compaction & Point-in-Time KV Recovery",
            "title_zh": "预写日志压缩与任意时间点 KV 快照恢复",
            "domain": "backend",
            "level": "senior",
            "template_type": "standard_60",
            "summary_en": "Implement transactional Write-Ahead Log crash recovery, LSM-Tree segment compaction with tombstone garbage collection, and MVCC point-in-time snapshot diffing.",
            "summary_zh": "实现支持事务原子提交与崩溃恢复的预写日志（WAL）重放器、带墓碑回收语义的 LSM-Tree 分段压缩引擎，以及基于 MVCC 的任意时间点 KV 快照对比查询。",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "WAL Durability, fsync Group Commit & Crash Recovery",
                    "topic_zh": "WAL 持久化、fsync 组提交与崩溃恢复权衡",
                    "prompt_en": "In a storage engine like RocksDB or PostgreSQL, why does calling `fsync()` on every single write throttle throughput dramatically, and how does group commit recover throughput without violating durability? Also explain how you detect and recover from a torn/partial WAL record written right as power is lost.",
                    "prompt_zh": "在 RocksDB 或 PostgreSQL 等存储引擎中，为何每次写入都立刻 `fsync()` 会严重限制吞吐？组提交（Group Commit）如何在不牺牲持久性的前提下大幅提升性能？当机器突然掉电导致 WAL 尾部写入半条残缺记录（Torn Write）时，系统如何检测并安全恢复？",
                    "key_points": [
                        "Per-write `fsync()` waits for physical disk/NVMe flush latency on every transaction; group commit batches concurrent writers into a single sequential write + single `fsync()` before acknowledging all callers",
                        "Each WAL record carries a length prefix and CRC32C checksum so crash recovery validates integrity and safely truncates any torn/corrupted trailing bytes",
                        "Periodic checkpoints / MemTable flushes advance the recovery LSN so restart only replays recent WAL segments rather than unbounded history",
                        "Durability trade-off spectrum: `fsync` per commit (zero loss) vs async periodic flush (risks losing last ~100ms on kernel crash) vs replicated quorum WAL (Raft/Paxos)",
                    ],
                    "follow_ups": [
                        "Why must the WAL record be persisted to disk BEFORE the corresponding data page or MemTable mutation is acknowledged as committed?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "LSM-Tree Compaction, Tombstone GC & MVCC Snapshot Isolation",
                    "topic_zh": "LSM-Tree 压缩、墓碑垃圾回收与 MVCC 快照隔离",
                    "prompt_en": "In an LSM-Tree key-value store, why does deleting a key write a tombstone marker instead of erasing the old entry in place? When is it actually safe to garbage-collect a tombstone during compaction, and how do long-running MVCC snapshot reads interact with compaction and write amplification?",
                    "prompt_zh": "在 LSM-Tree 存储引擎中，为什么删除操作必须写入墓碑标记（Tombstone）而非原地删除？压缩过程中何时才能安全回收墓碑？如果存在长时间运行的 MVCC 只读快照事务，会对压缩与空间放大产生什么影响？",
                    "key_points": [
                        "SSTables are immutable; a tombstone shadows older versions of the key sitting in lower levels so deleted keys do not 'resurrect' on reads",
                        "A tombstone can only be dropped at the bottommost compaction level (no older overlapping SSTables exist beneath) AND once its sequence number is older than the oldest active MVCC snapshot",
                        "Long-running snapshots pin older key versions and tombstones, causing space amplification and read amplification (scanning over many tombstones)",
                        "Size-tiered vs leveled compaction trade off write amplification (leveled higher) against read and space amplification (leveled lower)",
                    ],
                    "follow_ups": [
                        "What happens if a key is deleted, compacted prematurely without keeping the tombstone in an intermediate level, and later read?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Transactional WAL Replay & Crash Recovery",
                    "title_zh": "Part 1：事务预写日志重放与崩溃恢复",
                    "prompt_markdown_en": """### Background
After an unexpected power loss, your key-value database replays its append-only Write-Ahead Log (WAL) from disk to rebuild the committed in-memory KV state.

### Problem Statement
Write `replay_wal(records)` (JS/TS: `replayWal(records)`) that replays a chronologically ordered list of WAL record dicts and returns the final committed KV state `{key: value}` containing **only live (non-deleted) keys**.

Supported record formats:
- **Standalone auto-committed writes** (`"tx_id"` omitted or `None`/`null`):
  - `{"op": "PUT", "key": "k", "value": "v"}` -> immediately sets `kv[key] = value`.
  - `{"op": "DELETE", "key": "k"}` -> immediately removes `key` from `kv` if present.
- **Transactional operations** (non-empty string `"tx_id"`):
  - `{"op": "TX_BEGIN", "tx_id": "tx1"}` -> opens a write buffer for `"tx1"`.
  - `{"op": "PUT", "tx_id": "tx1", "key": "k", "value": "v"}` -> buffers `PUT(k, v)` if `"tx1"` is active.
  - `{"op": "DELETE", "tx_id": "tx1", "key": "k"}` -> buffers `DELETE(k)` if `"tx1"` is active.
  - `{"op": "TX_COMMIT", "tx_id": "tx1"}` -> if `"tx1"` is active, applies **all** buffered writes of `"tx1"` in order atomically to `kv` and closes `"tx1"`.
  - `{"op": "TX_ABORT", "tx_id": "tx1"}` -> discards all buffered writes of `"tx1"` and closes `"tx1"`.

### Constraints & Notes
- Any transaction still open at the end of `records` (missing `TX_COMMIT`, simulating a crash mid-transaction) is **uncommitted** and its buffered writes must be **ignored**.
- Because transactional writes take effect at `TX_COMMIT` time (not when buffered), an interleaved standalone write or earlier-committing transaction may be overwritten by a later `TX_COMMIT`!
- Safely ignore `PUT`/`DELETE`/`TX_COMMIT`/`TX_ABORT` referencing an unknown or already closed `tx_id`.

### Example
```text
records = [
  {"op": "PUT", "key": "a", "value": "1"},
  {"op": "TX_BEGIN", "tx_id": "t1"},
  {"op": "PUT", "tx_id": "t1", "key": "a", "value": "2"},
  {"op": "PUT", "tx_id": "t1", "key": "b", "value": "3"},
  {"op": "TX_BEGIN", "tx_id": "t2"},
  {"op": "PUT", "tx_id": "t2", "key": "c", "value": "9"},
  {"op": "TX_COMMIT", "tx_id": "t1"},
  {"op": "TX_ABORT", "tx_id": "t2"},
  {"op": "TX_BEGIN", "tx_id": "t3"},
  {"op": "DELETE", "tx_id": "t3", "key": "a"}
]
t1 commits (a="2", b="3"); t2 aborts; t3 never commits (crash).
Output: {"a": "2", "b": "3"}
```""",
                    "prompt_markdown_zh": """### 背景
数据库节点崩溃重启后，需要顺序重放磁盘上的预写日志（WAL），还原所有已提交的 KV 状态，并彻底丢弃回滚及未提交的脏事务。

### 题目要求
实现 `replay_wal(records)`（JS/TS 为 `replayWal`），重放按时间排序的 WAL 记录列表，返回最终存活的已提交键值字典 `{key: value}`：
- **独立自动提交记录**（无 `tx_id` 或 `tx_id` 为 `None`/`null`）：`PUT` 立即写入，`DELETE` 立即删除。
- **事务记录**（含非空 `tx_id`）：
  - `TX_BEGIN`：开启该事务的写缓冲；
  - `PUT` / `DELETE`：若该事务处于活跃态，按顺序暂存入缓冲；
  - `TX_COMMIT`：若处于活跃态，将该事务缓冲内的全部写操作按序原子应用到 `kv`，并关闭事务；
  - `TX_ABORT`：丢弃缓冲并关闭事务。
- 日志末尾仍未遇到 `TX_COMMIT` 的活跃事务（模拟崩溃前未提交）须全部丢弃；引用未知或已关闭 `tx_id` 的记录安全忽略。""",
                    "glossary_en": {
                        "Write-Ahead Log (WAL)": "An append-only durable log recording mutations before they are applied to primary storage pages, enabling crash recovery.",
                        "uncommitted transaction": "A transaction that began writing to the WAL without reaching a `TX_COMMIT` marker before a crash, which must be rolled back.",
                    },
                    "glossary_zh": {
                        "预写日志 (WAL)": "先顺序追加写入日志再应用到主存储的持久化机制，用于保证原子性与崩溃恢复。",
                        "未提交事务": "崩溃前仅有 `TX_BEGIN` 与写入记录但缺失 `TX_COMMIT` 的事务，重放时必须丢弃。",
                    },
                    "reading_traps": [
                        "Transactional writes take effect at TX_COMMIT order, NOT at the position of their buffered PUT/DELETE records",
                        "Uncommitted transactions at EOF must be discarded just like aborted transactions",
                        "A single transaction may PUT and then DELETE (or overwrite) the same key multiple times before committing",
                    ],
                    "entry_function": {
                        "python": "replay_wal",
                        "javascript": "replayWal",
                        "typescript": "replayWal",
                    },
                    "starter_code": {
                        "python": """def replay_wal(records: list[dict]) -> dict[str, str]:
    # Write your solution here
    pass
""",
                        "javascript": """function replayWal(records) {
  // Write your solution here
}
""",
                        "typescript": """function replayWal(records: Array<Record<string, any>>): Record<string, string> {
  // Write your solution here
  return {};
}
""",
                    },
                    "reference_solution": {
                        "python": """def replay_wal(records: list[dict]) -> dict[str, str]:
    kv: dict[str, str] = {}
    active_tx: dict[str, list[dict]] = {}

    for rec in records:
        op = rec["op"]
        tx_id = rec.get("tx_id")

        if op == "TX_BEGIN":
            if tx_id:
                active_tx[tx_id] = []
        elif op == "TX_COMMIT":
            if tx_id and tx_id in active_tx:
                for w in active_tx.pop(tx_id):
                    if w["op"] == "PUT":
                        kv[w["key"]] = w["value"]
                    elif w["op"] == "DELETE":
                        kv.pop(w["key"], None)
        elif op == "TX_ABORT":
            if tx_id:
                active_tx.pop(tx_id, None)
        elif op in ("PUT", "DELETE"):
            if tx_id:
                if tx_id in active_tx:
                    active_tx[tx_id].append(rec)
            else:
                if op == "PUT":
                    kv[rec["key"]] = rec["value"]
                else:
                    kv.pop(rec["key"], None)

    return kv
""",
                        "javascript": """function replayWal(records) {
  const kv = {};
  const activeTx = new Map();

  for (const rec of records) {
    const op = rec.op;
    const txId = rec.tx_id || null;

    if (op === "TX_BEGIN") {
      if (txId) activeTx.set(txId, []);
    } else if (op === "TX_COMMIT") {
      if (txId && activeTx.has(txId)) {
        const ops = activeTx.get(txId);
        activeTx.delete(txId);
        for (const w of ops) {
          if (w.op === "PUT") {
            kv[w.key] = w.value;
          } else if (w.op === "DELETE") {
            delete kv[w.key];
          }
        }
      }
    } else if (op === "TX_ABORT") {
      if (txId) activeTx.delete(txId);
    } else if (op === "PUT" || op === "DELETE") {
      if (txId) {
        if (activeTx.has(txId)) activeTx.get(txId).push(rec);
      } else if (op === "PUT") {
        kv[rec.key] = rec.value;
      } else {
        delete kv[rec.key];
      }
    }
  }
  return kv;
}
""",
                        "typescript": """function replayWal(records: Array<Record<string, any>>): Record<string, string> {
  const kv: Record<string, string> = {};
  const activeTx = new Map<string, Array<Record<string, any>>>();

  for (const rec of records) {
    const op: string = rec.op;
    const txId: string | null = rec.tx_id || null;

    if (op === "TX_BEGIN") {
      if (txId) activeTx.set(txId, []);
    } else if (op === "TX_COMMIT") {
      if (txId && activeTx.has(txId)) {
        const ops = activeTx.get(txId)!;
        activeTx.delete(txId);
        for (const w of ops) {
          if (w.op === "PUT") {
            kv[w.key] = w.value;
          } else if (w.op === "DELETE") {
            delete kv[w.key];
          }
        }
      }
    } else if (op === "TX_ABORT") {
      if (txId) activeTx.delete(txId);
    } else if (op === "PUT" || op === "DELETE") {
      if (txId) {
        if (activeTx.has(txId)) activeTx.get(txId)!.push(rec);
      } else if (op === "PUT") {
        kv[rec.key] = rec.value;
      } else {
        delete kv[rec.key];
      }
    }
  }
  return kv;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "commit_abort_and_uncommitted_crash_recovery",
                            "args": [[
                                {"op": "PUT", "key": "a", "value": "1"},
                                {"op": "TX_BEGIN", "tx_id": "t1"},
                                {"op": "PUT", "tx_id": "t1", "key": "a", "value": "2"},
                                {"op": "PUT", "tx_id": "t1", "key": "b", "value": "3"},
                                {"op": "TX_BEGIN", "tx_id": "t2"},
                                {"op": "PUT", "tx_id": "t2", "key": "c", "value": "9"},
                                {"op": "TX_COMMIT", "tx_id": "t1"},
                                {"op": "TX_ABORT", "tx_id": "t2"},
                                {"op": "TX_BEGIN", "tx_id": "t3"},
                                {"op": "DELETE", "tx_id": "t3", "key": "a"},
                            ]],
                            "expected": {"a": "2", "b": "3"},
                        },
                        {
                            "name": "commit_order_overrides_interleaved_standalone_write",
                            "args": [[
                                {"op": "TX_BEGIN", "tx_id": "t1"},
                                {"op": "PUT", "tx_id": "t1", "key": "k", "value": "from_tx"},
                                {"op": "PUT", "key": "k", "value": "standalone"},
                                {"op": "TX_COMMIT", "tx_id": "t1"},
                                {"op": "DELETE", "key": "missing_key"},
                            ]],
                            "expected": {"k": "from_tx"},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "unknown_tx_and_post_commit_writes_ignored",
                            "args": [[
                                {"op": "PUT", "tx_id": "ghost", "key": "x", "value": "1"},
                                {"op": "TX_BEGIN", "tx_id": "t1"},
                                {"op": "PUT", "tx_id": "t1", "key": "k", "value": "v1"},
                                {"op": "DELETE", "tx_id": "t1", "key": "k"},
                                {"op": "PUT", "tx_id": "t1", "key": "k", "value": "v2"},
                                {"op": "TX_COMMIT", "tx_id": "t1"},
                                {"op": "PUT", "tx_id": "t1", "key": "k", "value": "stale"},
                                {"op": "TX_COMMIT", "tx_id": "t1"},
                            ]],
                            "expected": {"k": "v2"},
                        },
                        {
                            "name": "empty_wal",
                            "args": [[]],
                            "expected": {},
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Maintain `kv` for committed state and `active_tx[tx_id] = []` for open transaction write buffers.",
                        "Buffer transactional `PUT`/`DELETE` records until `TX_COMMIT`, then replay them into `kv` in order and delete `tx_id` from `active_tx`.",
                        "On `TX_ABORT` delete `tx_id` from `active_tx`; anything still in `active_tx` at EOF is naturally discarded.",
                    ],
                    "hint_ladder_zh": [
                        "用 `kv` 存已提交状态，用 `active_tx[tx_id]` 缓存活跃事务的写操作列表。",
                        "遇到 `TX_COMMIT` 时按序重放缓冲记录并关闭事务；遇到 `TX_ABORT` 直接删除缓冲。",
                        "循环结束后仍残留在 `active_tx` 中的未提交事务天然被忽略。",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Multi-Segment Log Compaction & Tombstone GC",
                    "title_zh": "Part 2：LSM 分段日志压缩与墓碑垃圾回收",
                    "prompt_markdown_en": """### Background
As writes accumulate across immutable WAL/SSTable segments, duplicate overwrites and tombstones waste disk space and slow down lookups. Background compaction merges multiple segments into one sorted compacted segment.

### Problem Statement
Write `compact_segments(segments, is_bottom_level)` (JS/TS: `compactSegments(segments, isBottomLevel)`):
- `segments`: list of segments, where each segment is a list of record dicts:
  ```json
  {"lsn": 10, "op": "PUT", "key": "user:1", "value": "alice"}
  {"lsn": 14, "op": "DELETE", "key": "user:1", "value": null}
  ```
  (Every record has a unique positive integer Log Sequence Number `"lsn"`, `"op"` is `"PUT"` or `"DELETE"`, and `"value"` is a string for `"PUT"` or `None`/`null` for `"DELETE"`.)
- `is_bottom_level`: boolean indicating whether this compaction reaches the **bottommost storage level** (no older immutable segments exist below it).

Compaction rules:
1. Across all input segments, retain **only the single newest record (largest `lsn`)** for each unique `key`.
2. **Tombstone garbage collection**:
   - If `is_bottom_level` is `True`: **drop** any key whose newest record is `"DELETE"` (safe to purge tombstones since no older levels can resurrect the key!).
   - If `is_bottom_level` is `False`: **preserve** `"DELETE"` tombstones (`{"lsn": ..., "op": "DELETE", "key": ..., "value": None}`) so older entries in deeper levels remain shadowed!
3. Sort all surviving records in `"compacted"` by **lexicographically ascending `"key"`**.

Return:
```json
{
  "compacted": [{"lsn": ..., "op": ..., "key": ..., "value": ...}, ...],
  "dropped_records": int,
  "tombstones_kept": int
}
```
- `dropped_records = total_input_records - len(compacted)`.
- `tombstones_kept` = count of `"DELETE"` records retained in `"compacted"` (`0` when `is_bottom_level` is `True`).

### Example
```text
segments = [
  [{"lsn": 1, "op": "PUT", "key": "b", "value": "1"}, {"lsn": 2, "op": "PUT", "key": "a", "value": "1"}],
  [{"lsn": 5, "op": "DELETE", "key": "a", "value": null}, {"lsn": 6, "op": "PUT", "key": "b", "value": "2"}]
]
If is_bottom_level = False:
  compacted: [
    {"lsn": 5, "op": "DELETE", "key": "a", "value": null},
    {"lsn": 6, "op": "PUT", "key": "b", "value": "2"}
  ]
  dropped_records: 2, tombstones_kept: 1
If is_bottom_level = True:
  compacted: [{"lsn": 6, "op": "PUT", "key": "b", "value": "2"}]
  dropped_records: 3, tombstones_kept: 0
```""",
                    "prompt_markdown_zh": """### 背景
随着不可变日志分段 / SSTable 不断增长，历史覆盖写入与删除墓碑会持续占用磁盘空间。后台压缩（Compaction）负责将多个分段归并为单个按键有序的新分段。

### 题目要求
实现 `compact_segments(segments, is_bottom_level)`（JS/TS 为 `compactSegments`）：
- `segments`：分段列表，每条记录为 `{"lsn": int, "op": "PUT" | "DELETE", "key": str, "value": str | None}`（每条记录的 `lsn` 唯一）。
- 归并规则：
  1. 对每个 `key` 仅保留全局 **`lsn` 最大**的那一条最新记录；
  2. **墓碑回收**：若 `is_bottom_level` 为 `True`（最底层，下方无更老分段），丢弃所有最新操作为 `"DELETE"` 的键；若为 `False`，必须保留这些 `"DELETE"` 墓碑（`value` 为 `None`/`null`）防止底层旧值复活；
  3. 将保留记录按 `key` 字典序升序输出到 `compacted`。

返回 `{"compacted": [...], "dropped_records": 输入总记录数 - len(compacted), "tombstones_kept": compacted 中 DELETE 记录数}`。""",
                    "glossary_en": {
                        "tombstone": "A special deletion marker stored in an LSM-Tree to mask older versions of a deleted key in lower levels.",
                        "LSN (Log Sequence Number)": "A monotonically increasing integer establishing a total order across storage engine writes.",
                    },
                    "glossary_zh": {
                        "墓碑标记 (Tombstone)": "LSM-Tree 中代表键已删除的特殊记录，用于遮蔽底层 SSTable 中的历史旧值。",
                        "日志序列号 (LSN)": "单调递增的全局写入序号，决定多版本冲突时谁是最新值。",
                    },
                    "reading_traps": [
                        "Always compare by LSN (largest lsn wins) rather than relying solely on segment array position",
                        "Preserve DELETE tombstones when is_bottom_level=False and drop them ONLY when is_bottom_level=True",
                        "Ensure kept DELETE tombstones normalize value to None/null and output compacted sorted by key",
                    ],
                    "entry_function": {
                        "python": "compact_segments",
                        "javascript": "compactSegments",
                        "typescript": "compactSegments",
                    },
                    "starter_code": {
                        "python": """def compact_segments(segments: list[list[dict]], is_bottom_level: bool) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function compactSegments(segments, isBottomLevel) {
  // Write your solution here
}
""",
                        "typescript": """function compactSegments(
  segments: Array<Array<Record<string, any>>>,
  isBottomLevel: boolean
): Record<string, any> {
  // Write your solution here
  return { compacted: [], dropped_records: 0, tombstones_kept: 0 };
}
""",
                    },
                    "reference_solution": {
                        "python": """def compact_segments(segments: list[list[dict]], is_bottom_level: bool) -> dict:
    total_records = 0
    latest_by_key: dict[str, dict] = {}

    for seg in segments:
        for rec in seg:
            total_records += 1
            k = rec["key"]
            if k not in latest_by_key or rec["lsn"] > latest_by_key[k]["lsn"]:
                latest_by_key[k] = {
                    "lsn": rec["lsn"],
                    "op": rec["op"],
                    "key": k,
                    "value": None if rec["op"] == "DELETE" else rec.get("value"),
                }

    compacted: list[dict] = []
    tombstones_kept = 0
    for k in sorted(latest_by_key.keys()):
        rec = latest_by_key[k]
        if rec["op"] == "DELETE":
            if is_bottom_level:
                continue
            tombstones_kept += 1
        compacted.append(rec)

    return {
        "compacted": compacted,
        "dropped_records": total_records - len(compacted),
        "tombstones_kept": tombstones_kept,
    }
""",
                        "javascript": """function compactSegments(segments, isBottomLevel) {
  let totalRecords = 0;
  const latestByKey = new Map();

  for (const seg of segments) {
    for (const rec of seg) {
      totalRecords += 1;
      const k = rec.key;
      const prev = latestByKey.get(k);
      if (!prev || rec.lsn > prev.lsn) {
        latestByKey.set(k, {
          lsn: rec.lsn,
          op: rec.op,
          key: k,
          value: rec.op === "DELETE" ? null : rec.value,
        });
      }
    }
  }

  const keys = Array.from(latestByKey.keys()).sort();
  const compacted = [];
  let tombstones_kept = 0;
  for (const k of keys) {
    const rec = latestByKey.get(k);
    if (rec.op === "DELETE") {
      if (isBottomLevel) continue;
      tombstones_kept += 1;
    }
    compacted.push(rec);
  }

  return {
    compacted,
    dropped_records: totalRecords - compacted.length,
    tombstones_kept,
  };
}
""",
                        "typescript": """function compactSegments(
  segments: Array<Array<Record<string, any>>>,
  isBottomLevel: boolean
): Record<string, any> {
  let totalRecords = 0;
  const latestByKey = new Map<string, Record<string, any>>();

  for (const seg of segments) {
    for (const rec of seg) {
      totalRecords += 1;
      const k: string = rec.key;
      const prev = latestByKey.get(k);
      if (!prev || rec.lsn > prev.lsn) {
        latestByKey.set(k, {
          lsn: rec.lsn,
          op: rec.op,
          key: k,
          value: rec.op === "DELETE" ? null : rec.value,
        });
      }
    }
  }

  const keys = Array.from(latestByKey.keys()).sort();
  const compacted: Array<Record<string, any>> = [];
  let tombstones_kept = 0;
  for (const k of keys) {
    const rec = latestByKey.get(k)!;
    if (rec.op === "DELETE") {
      if (isBottomLevel) continue;
      tombstones_kept += 1;
    }
    compacted.push(rec);
  }

  return {
    compacted,
    dropped_records: totalRecords - compacted.length,
    tombstones_kept,
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "non_bottom_level_preserves_tombstone",
                            "args": [
                                [
                                    [
                                        {"lsn": 1, "op": "PUT", "key": "b", "value": "1"},
                                        {"lsn": 2, "op": "PUT", "key": "a", "value": "1"},
                                    ],
                                    [
                                        {"lsn": 5, "op": "DELETE", "key": "a", "value": None},
                                        {"lsn": 6, "op": "PUT", "key": "b", "value": "2"},
                                    ],
                                ],
                                False,
                            ],
                            "expected": {
                                "compacted": [
                                    {"lsn": 5, "op": "DELETE", "key": "a", "value": None},
                                    {"lsn": 6, "op": "PUT", "key": "b", "value": "2"},
                                ],
                                "dropped_records": 2,
                                "tombstones_kept": 1,
                            },
                        },
                        {
                            "name": "bottom_level_garbage_collects_tombstones",
                            "args": [
                                [
                                    [
                                        {"lsn": 1, "op": "PUT", "key": "b", "value": "1"},
                                        {"lsn": 2, "op": "PUT", "key": "a", "value": "1"},
                                    ],
                                    [
                                        {"lsn": 5, "op": "DELETE", "key": "a", "value": None},
                                        {"lsn": 6, "op": "PUT", "key": "b", "value": "2"},
                                    ],
                                ],
                                True,
                            ],
                            "expected": {
                                "compacted": [
                                    {"lsn": 6, "op": "PUT", "key": "b", "value": "2"},
                                ],
                                "dropped_records": 3,
                                "tombstones_kept": 0,
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "re_put_after_delete_resurrects_key_by_higher_lsn",
                            "args": [
                                [
                                    [{"lsn": 10, "op": "DELETE", "key": "k", "value": None}],
                                    [{"lsn": 4, "op": "PUT", "key": "k", "value": "old"}, {"lsn": 15, "op": "PUT", "key": "k", "value": "reborn"}],
                                ],
                                True,
                            ],
                            "expected": {
                                "compacted": [{"lsn": 15, "op": "PUT", "key": "k", "value": "reborn"}],
                                "dropped_records": 2,
                                "tombstones_kept": 0,
                            },
                        },
                        {
                            "name": "empty_segments",
                            "args": [[[], []], False],
                            "expected": {"compacted": [], "dropped_records": 0, "tombstones_kept": 0},
                        },
                    ],
                    "expected_complexity": {"time": "O(N + K log K)", "space": "O(K)"},
                    "hint_ladder": [
                        "Scan all records across segments tracking `total_records` and keeping only the record with maximum `lsn` per `key`.",
                        "Iterate sorted keys: if `rec['op'] == 'DELETE'` and `is_bottom_level`, skip it; otherwise include it (and increment `tombstones_kept` if `DELETE`).",
                        "Compute `dropped_records = total_records - len(compacted)`.",
                    ],
                    "hint_ladder_zh": [
                        "遍历所有分段的全部记录，统计总条数并按 `key` 仅保留 `lsn` 最大的记录。",
                        "按 `key` 排序输出：`is_bottom_level=True` 时过滤 `DELETE`，否则保留并统计 `tombstones_kept`。",
                        "`dropped_records` 等于总输入记录数减去压缩后记录数。",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Point-in-Time MVCC Snapshot Recovery & Key History Diff",
                    "title_zh": "Part 3：任意时间点 MVCC 快照恢复与历史差异对比",
                    "prompt_markdown_en": """### Background
To audit data corruption or investigate an accidental deployment bug, engineers run Point-in-Time Recovery (PITR) queries comparing the database's exact MVCC snapshot at timestamp `t1` against timestamp `t2`.

### Problem Statement
Write `query_mvcc_diff(wal_records, t1, t2)` (JS/TS: `queryMvccDiff(walRecords, t1, t2)`):
- `wal_records`: chronologically ordered (non-decreasing integer `"ts"`) list of WAL records with the same operations as Part 1, except every record carries an integer `"ts"` timestamp:
  - Standalone: `{"ts": int, "op": "PUT", "key": str, "value": str}` or `{"ts": int, "op": "DELETE", "key": str}`
  - Transactional:
    - `{"ts": int, "op": "TX_BEGIN", "tx_id": str}`
    - `{"ts": int, "op": "PUT", "tx_id": str, "key": str, "value": str}`
    - `{"ts": int, "op": "DELETE", "tx_id": str, "key": str}`
    - `{"ts": int, "op": "TX_COMMIT", "tx_id": str}`
    - `{"ts": int, "op": "TX_ABORT", "tx_id": str}`
- `t1 <= t2`: integer snapshot timestamps.

Exact MVCC visibility semantics for `snapshot(T)`:
- A standalone write is visible in `snapshot(T)` iff its record has `ts <= T`.
- A transaction's writes become visible atomically in `snapshot(T)` iff its **`TX_COMMIT`** record has `ts <= T` (so a transaction that started and wrote before `T` but committed **after** `T` is **NOT** visible in `snapshot(T)`!).
- Replaying all records with `ts <= T` in log order using Part 1's atomic commit semantics yields the exact committed `snapshot(T)`.

Diff between `snap1 = snapshot(t1)` and `snap2 = snapshot(t2)`:
- `"added"`: sorted list of keys absent from `snap1` and present in `snap2`.
- `"deleted"`: sorted list of keys present in `snap1` and absent from `snap2`.
- `"modified"`: sorted list of keys present in **both** `snap1` and `snap2` with `snap1[k] != snap2[k]`.
  (If a key changed between `t1` and `t2` and then reverted to its exact `t1` value by `t2`, it is unchanged and omitted from all 3 diff lists!)

Return:
```json
{
  "snapshot_t1": {"<key>": "<val>"},
  "snapshot_t2": {"<key>": "<val>"},
  "diff": {
    "added": [...],
    "deleted": [...],
    "modified": [...]
  }
}
```

### Example
```text
wal_records = [
  {"ts": 1,  "op": "PUT",       "key": "a", "value": "1"},
  {"ts": 2,  "op": "PUT",       "key": "b", "value": "1"},
  {"ts": 5,  "op": "TX_BEGIN",  "tx_id": "tx1"},
  {"ts": 6,  "op": "PUT",       "tx_id": "tx1", "key": "a", "value": "2"},
  {"ts": 7,  "op": "DELETE",    "tx_id": "tx1", "key": "b"},
  {"ts": 8,  "op": "PUT",       "tx_id": "tx1", "key": "c", "value": "9"},
  {"ts": 15, "op": "TX_COMMIT", "tx_id": "tx1"}
]
t1 = 10, t2 = 20:
- At t1=10: tx1 has NOT committed yet! snapshot_t1 = {"a": "1", "b": "1"}
- At t2=20: tx1 committed at ts=15!    snapshot_t2 = {"a": "2", "c": "9"}
- diff: added=["c"], deleted=["b"], modified=["a"]
```""",
                    "prompt_markdown_zh": """### 背景
当线上发生误删或脏写事故时，工程师需要利用任意时间点恢复（PITR）能力，对比数据库在 `t1` 与 `t2` 两个时刻的 MVCC 快照，精准列出新增、删除与变更的键集合。

### 题目要求
实现 `query_mvcc_diff(wal_records, t1, t2)`（JS/TS 为 `queryMvccDiff`）：
- `wal_records` 按非递减时间戳 `ts` 排列，包含与 Part 1 相同的独立写与事务记录，每条均携带整数 `"ts"`。
- **MVCC 可见性规则**：在时刻 `T` 的快照 `snapshot(T)` 中，独立写仅当 `ts <= T` 时可见；事务的全部写入仅当其 `TX_COMMIT` 记录满足 `ts <= T` 时才在提交位置原子可见（若事务在 `T` 前写入但在 `T` 后才提交，则在 `T` 时刻不可见！）。
- 对比 `snap1 = snapshot(t1)` 与 `snap2 = snapshot(t2)`（`t1 <= t2`）：
  - `"added"`：`snap1` 无且 `snap2` 有的键（升序）；
  - `"deleted"`：`snap1` 有且 `snap2` 无的键（升序）；
  - `"modified"`：两侧均有且值不相等的键（升序；若中途修改后又改回原值则不算变更）。

返回 `{"snapshot_t1": ..., "snapshot_t2": ..., "diff": {"added": [...], "deleted": [...], "modified": [...]}}`。""",
                    "glossary_en": {
                        "MVCC (Multi-Version Concurrency Control)": "Concurrency scheme allowing readers to observe a consistent committed snapshot as of a specific point in time without blocking writers.",
                        "PITR (Point-in-Time Recovery)": "Replaying logs up to a chosen timestamp cutoff to reconstruct historical database state.",
                    },
                    "glossary_zh": {
                        "MVCC（多版本并发控制）": "通过维护提交版本视图，使读请求能够无锁读取指定时间点的一致性快照。",
                        "PITR（任意时间点恢复）": "将日志重放至目标截止时间戳以还原数据库历史状态的能力。",
                    },
                    "reading_traps": [
                        "A transaction that writes at ts <= t1 but commits at ts > t1 MUST NOT appear in snapshot_t1",
                        "A key deleted and re-inserted with the exact same value between t1 and t2 is NOT in added/deleted/modified",
                        "Standalone writes and TX_COMMIT records at exact timestamp ts == t1 ARE included in snapshot_t1",
                    ],
                    "entry_function": {
                        "python": "query_mvcc_diff",
                        "javascript": "queryMvccDiff",
                        "typescript": "queryMvccDiff",
                    },
                    "starter_code": {
                        "python": """def query_mvcc_diff(wal_records: list[dict], t1: int, t2: int) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function queryMvccDiff(walRecords, t1, t2) {
  // Write your solution here
}
""",
                        "typescript": """function queryMvccDiff(
  walRecords: Array<Record<string, any>>,
  t1: number,
  t2: number
): Record<string, any> {
  // Write your solution here
  return { snapshot_t1: {}, snapshot_t2: {}, diff: { added: [], deleted: [], modified: [] } };
}
""",
                    },
                    "reference_solution": {
                        "python": """def query_mvcc_diff(wal_records: list[dict], t1: int, t2: int) -> dict:
    def snapshot_at(cutoff: int) -> dict[str, str]:
        kv: dict[str, str] = {}
        active_tx: dict[str, list[dict]] = {}
        for rec in wal_records:
            if rec["ts"] > cutoff:
                break
            op = rec["op"]
            tx_id = rec.get("tx_id")
            if op == "TX_BEGIN":
                if tx_id:
                    active_tx[tx_id] = []
            elif op == "TX_COMMIT":
                if tx_id and tx_id in active_tx:
                    for w in active_tx.pop(tx_id):
                        if w["op"] == "PUT":
                            kv[w["key"]] = w["value"]
                        elif w["op"] == "DELETE":
                            kv.pop(w["key"], None)
            elif op == "TX_ABORT":
                if tx_id:
                    active_tx.pop(tx_id, None)
            elif op in ("PUT", "DELETE"):
                if tx_id:
                    if tx_id in active_tx:
                        active_tx[tx_id].append(rec)
                else:
                    if op == "PUT":
                        kv[rec["key"]] = rec["value"]
                    else:
                        kv.pop(rec["key"], None)
        return kv

    snap1 = snapshot_at(t1)
    snap2 = snapshot_at(t2)

    added = sorted(k for k in snap2 if k not in snap1)
    deleted = sorted(k for k in snap1 if k not in snap2)
    modified = sorted(k for k in snap1 if k in snap2 and snap1[k] != snap2[k])

    return {
        "snapshot_t1": snap1,
        "snapshot_t2": snap2,
        "diff": {
            "added": added,
            "deleted": deleted,
            "modified": modified,
        },
    }
""",
                        "javascript": """function queryMvccDiff(walRecords, t1, t2) {
  function snapshotAt(cutoff) {
    const kv = {};
    const activeTx = new Map();
    for (const rec of walRecords) {
      if (rec.ts > cutoff) break;
      const op = rec.op;
      const txId = rec.tx_id || null;
      if (op === "TX_BEGIN") {
        if (txId) activeTx.set(txId, []);
      } else if (op === "TX_COMMIT") {
        if (txId && activeTx.has(txId)) {
          const ops = activeTx.get(txId);
          activeTx.delete(txId);
          for (const w of ops) {
            if (w.op === "PUT") kv[w.key] = w.value;
            else if (w.op === "DELETE") delete kv[w.key];
          }
        }
      } else if (op === "TX_ABORT") {
        if (txId) activeTx.delete(txId);
      } else if (op === "PUT" || op === "DELETE") {
        if (txId) {
          if (activeTx.has(txId)) activeTx.get(txId).push(rec);
        } else if (op === "PUT") {
          kv[rec.key] = rec.value;
        } else {
          delete kv[rec.key];
        }
      }
    }
    return kv;
  }

  const snap1 = snapshotAt(t1);
  const snap2 = snapshotAt(t2);
  const added = Object.keys(snap2)
    .filter((k) => !Object.prototype.hasOwnProperty.call(snap1, k))
    .sort();
  const deleted = Object.keys(snap1)
    .filter((k) => !Object.prototype.hasOwnProperty.call(snap2, k))
    .sort();
  const modified = Object.keys(snap1)
    .filter((k) => Object.prototype.hasOwnProperty.call(snap2, k) && snap1[k] !== snap2[k])
    .sort();

  return {
    snapshot_t1: snap1,
    snapshot_t2: snap2,
    diff: { added, deleted, modified },
  };
}
""",
                        "typescript": """function queryMvccDiff(
  walRecords: Array<Record<string, any>>,
  t1: number,
  t2: number
): Record<string, any> {
  function snapshotAt(cutoff: number): Record<string, string> {
    const kv: Record<string, string> = {};
    const activeTx = new Map<string, Array<Record<string, any>>>();
    for (const rec of walRecords) {
      if (rec.ts > cutoff) break;
      const op: string = rec.op;
      const txId: string | null = rec.tx_id || null;
      if (op === "TX_BEGIN") {
        if (txId) activeTx.set(txId, []);
      } else if (op === "TX_COMMIT") {
        if (txId && activeTx.has(txId)) {
          const ops = activeTx.get(txId)!;
          activeTx.delete(txId);
          for (const w of ops) {
            if (w.op === "PUT") kv[w.key] = w.value;
            else if (w.op === "DELETE") delete kv[w.key];
          }
        }
      } else if (op === "TX_ABORT") {
        if (txId) activeTx.delete(txId);
      } else if (op === "PUT" || op === "DELETE") {
        if (txId) {
          if (activeTx.has(txId)) activeTx.get(txId)!.push(rec);
        } else if (op === "PUT") {
          kv[rec.key] = rec.value;
        } else {
          delete kv[rec.key];
        }
      }
    }
    return kv;
  }

  const snap1 = snapshotAt(t1);
  const snap2 = snapshotAt(t2);
  const added = Object.keys(snap2)
    .filter((k) => !Object.prototype.hasOwnProperty.call(snap1, k))
    .sort();
  const deleted = Object.keys(snap1)
    .filter((k) => !Object.prototype.hasOwnProperty.call(snap2, k))
    .sort();
  const modified = Object.keys(snap1)
    .filter((k) => Object.prototype.hasOwnProperty.call(snap2, k) && snap1[k] !== snap2[k])
    .sort();

  return {
    snapshot_t1: snap1,
    snapshot_t2: snap2,
    diff: { added, deleted, modified },
  };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "tx_commits_between_t1_and_t2",
                            "args": [
                                [
                                    {"ts": 1, "op": "PUT", "key": "a", "value": "1"},
                                    {"ts": 2, "op": "PUT", "key": "b", "value": "1"},
                                    {"ts": 5, "op": "TX_BEGIN", "tx_id": "tx1"},
                                    {"ts": 6, "op": "PUT", "tx_id": "tx1", "key": "a", "value": "2"},
                                    {"ts": 7, "op": "DELETE", "tx_id": "tx1", "key": "b"},
                                    {"ts": 8, "op": "PUT", "tx_id": "tx1", "key": "c", "value": "9"},
                                    {"ts": 15, "op": "TX_COMMIT", "tx_id": "tx1"},
                                ],
                                10,
                                20,
                            ],
                            "expected": {
                                "snapshot_t1": {"a": "1", "b": "1"},
                                "snapshot_t2": {"a": "2", "c": "9"},
                                "diff": {"added": ["c"], "deleted": ["b"], "modified": ["a"]},
                            },
                        },
                        {
                            "name": "revert_to_original_value_is_not_modified",
                            "args": [
                                [
                                    {"ts": 1, "op": "PUT", "key": "x", "value": "v1"},
                                    {"ts": 5, "op": "PUT", "key": "x", "value": "v2"},
                                    {"ts": 8, "op": "DELETE", "key": "x"},
                                    {"ts": 9, "op": "PUT", "key": "x", "value": "v1"},
                                    {"ts": 10, "op": "PUT", "key": "y", "value": "new"},
                                ],
                                2,
                                10,
                            ],
                            "expected": {
                                "snapshot_t1": {"x": "v1"},
                                "snapshot_t2": {"x": "v1", "y": "new"},
                                "diff": {"added": ["y"], "deleted": [], "modified": []},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "exact_boundary_ts_and_aborted_tx_ignored",
                            "args": [
                                [
                                    {"ts": 5, "op": "TX_BEGIN", "tx_id": "t1"},
                                    {"ts": 6, "op": "PUT", "tx_id": "t1", "key": "k1", "value": "a"},
                                    {"ts": 10, "op": "TX_COMMIT", "tx_id": "t1"},
                                    {"ts": 10, "op": "TX_BEGIN", "tx_id": "t2"},
                                    {"ts": 11, "op": "PUT", "tx_id": "t2", "key": "k2", "value": "b"},
                                    {"ts": 12, "op": "TX_ABORT", "tx_id": "t2"},
                                    {"ts": 20, "op": "PUT", "key": "k3", "value": "c"},
                                ],
                                10,
                                15,
                            ],
                            "expected": {
                                "snapshot_t1": {"k1": "a"},
                                "snapshot_t2": {"k1": "a"},
                                "diff": {"added": [], "deleted": [], "modified": []},
                            },
                        },
                        {
                            "name": "before_any_writes_t1_and_same_timestamp_t1_eq_t2",
                            "args": [
                                [
                                    {"ts": 5, "op": "PUT", "key": "z", "value": "1"},
                                    {"ts": 5, "op": "PUT", "key": "a", "value": "2"},
                                ],
                                0,
                                5,
                            ],
                            "expected": {
                                "snapshot_t1": {},
                                "snapshot_t2": {"z": "1", "a": "2"},
                                "diff": {"added": ["a", "z"], "deleted": [], "modified": []},
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N + K log K)", "space": "O(N)"},
                    "hint_ladder": [
                        "Write a helper `snapshot_at(cutoff)` that replays `wal_records` stopping as soon as `rec['ts'] > cutoff`, reusing Part 1's transactional replay.",
                        "Because uncommitted transactions at `cutoff` have not yet seen `TX_COMMIT`, their buffered writes are automatically excluded.",
                        "Compute `added`, `deleted`, and `modified` by comparing the two resulting snapshot dicts `snap1` and `snap2` directly.",
                    ],
                    "hint_ladder_zh": [
                        "封装 `snapshot_at(cutoff)`：复用 Part 1 重放逻辑并在 `rec['ts'] > cutoff` 时停止。",
                        "截止时刻尚未见到 `TX_COMMIT` 的事务缓冲会自动被丢弃，天然满足 MVCC 提交可见性。",
                        "直接对比 `snap1` 与 `snap2` 的键集合与键值，分别排序得到 `added`、`deleted`、`modified`。",
                    ],
                },
            ],
        },
    },
]
