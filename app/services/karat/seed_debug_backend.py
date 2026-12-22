"""Debug & Modify starter-code variants for all 14 Backend Karat seed question sets."""
from __future__ import annotations

from typing import Any

DEBUG_VARIANTS_BACKEND: dict[str, dict[int, dict[str, Any]]] = {
    # =========================================================================
    # 1. backend-badge-audit-mid
    # =========================================================================
    "backend-badge-audit-mid": {
        1: {
            "debug_task_note_en": (
                "A colleague's initial badge-audit implementation is pre-loaded in the editor, "
                "but it has subtle state-tracking and end-of-day bugs. Read through the code, "
                "run Sample Tests to inspect the failures, explain the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一位同事编写的初版门禁审计代码，其中包含隐蔽的状态跟踪与日终收尾缺陷。"
                "请先阅读代码并运行样例测试定位失败原因，口头说明根因后完成修复。"
            ),
            "debug_bugs_rubric": [
                "Missing end-of-day flush: employees still inside the building at the end of the log are never added to missing_exit / 遗漏日终检查：日志结束时仍在楼内的员工未加入 missing_exit。",
                "Double-enter state corruption: seeing a second 'enter' while already inside mistakenly removes the employee from the inside set instead of keeping them inside, causing a later valid 'exit' to be falsely flagged in missing_enter / 连续 enter 状态错误：重复 enter 时误将员工移出 inside 集合，导致后续正常 exit 被误判为 missing_enter。",
                "Missing alphabetical sorting: output lists preserve encounter order instead of sorting names alphabetically / 缺少字母排序：输出列表仅保留遍历顺序而未按字母序排列。",
            ],
            "debug_starter_code": {
                "python": '''def find_mismatched_entries(records: list[list[str]]) -> list[list[str]]:
    inside: set[str] = set()
    missing_exit: list[str] = []
    missing_enter: list[str] = []

    for name, action in records:
        if action == "enter":
            if name in inside:
                if name not in missing_exit:
                    missing_exit.append(name)
                inside.remove(name)
            else:
                inside.add(name)
        elif action == "exit":
            if name not in inside:
                if name not in missing_enter:
                    missing_enter.append(name)
            else:
                inside.remove(name)

    return [missing_exit, missing_enter]


if __name__ == "__main__":
    sample = [
        ["Paul", "enter"],
        ["Paul", "enter"],
        ["Curtis", "exit"],
        ["Paul", "exit"],
        ["Martha", "enter"],
        ["Martha", "exit"],
        ["Jennifer", "enter"],
    ]
    print(find_mismatched_entries(sample))
''',
                "javascript": '''function findMismatchedEntries(records) {
  const inside = new Set();
  const missingExit = [];
  const missingEnter = [];

  for (const [name, action] of records) {
    if (action === "enter") {
      if (inside.has(name)) {
        if (!missingExit.includes(name)) missingExit.push(name);
        inside.delete(name);
      } else {
        inside.add(name);
      }
    } else if (action === "exit") {
      if (!inside.has(name)) {
        if (!missingEnter.includes(name)) missingEnter.push(name);
      } else {
        inside.delete(name);
      }
    }
  }

  return [missingExit, missingEnter];
}

const sample = [
  ["Paul", "enter"],
  ["Paul", "enter"],
  ["Curtis", "exit"],
  ["Paul", "exit"],
  ["Martha", "enter"],
  ["Martha", "exit"],
  ["Jennifer", "enter"],
];
console.log(findMismatchedEntries(sample));
''',
                "typescript": '''function findMismatchedEntries(records: [string, string][]): [string[], string[]] {
  const inside = new Set<string>();
  const missingExit: string[] = [];
  const missingEnter: string[] = [];

  for (const [name, action] of records) {
    if (action === "enter") {
      if (inside.has(name)) {
        if (!missingExit.includes(name)) missingExit.push(name);
        inside.delete(name);
      } else {
        inside.add(name);
      }
    } else if (action === "exit") {
      if (!inside.has(name)) {
        if (!missingEnter.includes(name)) missingEnter.push(name);
      } else {
        inside.delete(name);
      }
    }
  }

  return [missingExit, missingEnter];
}

const sample: [string, string][] = [
  ["Paul", "enter"],
  ["Paul", "enter"],
  ["Curtis", "exit"],
  ["Paul", "exit"],
  ["Martha", "enter"],
  ["Martha", "exit"],
  ["Jennifer", "enter"],
];
console.log(findMismatchedEntries(sample));
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing burst-access detector is pre-loaded in the editor, "
                "but it mishandles hour boundaries and truncates qualifying windows. "
                "Read the code, run Sample Tests, diagnose the defects aloud, and fix them."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份高频刷卡检测的初版实现，但它在跨小时时间差计算与窗口截断上存在逻辑缺陷。"
                "请阅读代码并运行样例测试定位问题，口头解释原因后完成修复。"
            ),
            "debug_bugs_rubric": [
                "Raw HHMM integer subtraction instead of minutes since midnight: comparing int(t2) - int(t1) <= 60 fails across hour boundaries where 1405 - 1315 = 90 numerically even though it is only 50 minutes / 直接用 HHMM 整数相减而非换算为分钟数：跨小时边界时 1405 - 1315 = 90 > 60，但实际仅相隔 50 分钟。",
                "Truncates window to 3 swipes: slices only entries[i : i + 3] instead of returning all swipes within the earliest qualifying 60-minute window / 截断窗口结果：只返回前 3 次刷卡而非最早满足条件窗口内的全部刷卡记录。",
            ],
            "debug_starter_code": {
                "python": '''def find_burst_access(badge_times: list[list[str]]) -> dict[str, list[str]]:
    by_user: dict[str, list[tuple[int, str]]] = {}
    for name, t_str in badge_times:
        by_user.setdefault(name, []).append((int(t_str), t_str))

    result: dict[str, list[str]] = {}
    for name, entries in by_user.items():
        entries.sort(key=lambda x: x[0])
        n = len(entries)
        for i in range(n - 2):
            if entries[i + 2][0] - entries[i][0] <= 60:
                result[name] = [entries[k][1] for k in range(i, i + 3)]
                break
    return result


if __name__ == "__main__":
    sample = [
        ["Paul", "1355"], ["Paul", "1315"], ["Paul", "1405"], ["Paul", "1320"],
        ["John", "830"], ["John", "835"], ["John", "855"], ["John", "915"], ["John", "930"],
    ]
    print(find_burst_access(sample))
''',
                "javascript": '''function findBurstAccess(badgeTimes) {
  const byUser = new Map();
  for (const [name, tStr] of badgeTimes) {
    if (!byUser.has(name)) byUser.set(name, []);
    byUser.get(name).push([parseInt(tStr, 10), tStr]);
  }

  const result = {};
  for (const [name, entries] of byUser.entries()) {
    entries.sort((a, b) => a[0] - b[0]);
    for (let i = 0; i <= entries.length - 3; i++) {
      if (entries[i + 2][0] - entries[i][0] <= 60) {
        result[name] = entries.slice(i, i + 3).map((e) => e[1]);
        break;
      }
    }
  }
  return result;
}

const sample = [
  ["Paul", "1355"], ["Paul", "1315"], ["Paul", "1405"], ["Paul", "1320"],
  ["John", "830"], ["John", "835"], ["John", "855"], ["John", "915"], ["John", "930"],
];
console.log(findBurstAccess(sample));
''',
                "typescript": '''function findBurstAccess(badgeTimes: [string, string][]): Record<string, string[]> {
  const byUser = new Map<string, [number, string][]>();
  for (const [name, tStr] of badgeTimes) {
    const list = byUser.get(name) ?? [];
    list.push([parseInt(tStr, 10), tStr]);
    byUser.set(name, list);
  }

  const result: Record<string, string[]> = {};
  for (const [name, entries] of byUser.entries()) {
    entries.sort((a, b) => a[0] - b[0]);
    for (let i = 0; i <= entries.length - 3; i++) {
      if (entries[i + 2][0] - entries[i][0] <= 60) {
        result[name] = entries.slice(i, i + 3).map((e) => e[1]);
        break;
      }
    }
  }
  return result;
}
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's sweep-line peak-occupancy implementation is pre-loaded in the editor, "
                "but it mishandles touching interval boundaries and tie-breaking across equal peaks. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份峰值在楼人数统计的扫描线初版代码，但它在相接时间点边界与并列峰值取舍上存在缺陷。"
                "请先读码并运行样例测试分析失败原因，口头说明根因后修复代码。"
            ),
            "debug_bugs_rubric": [
                "Wrong event ordering at identical timestamps: sorts enters (+1) before exits (-1) and checks peak per-event instead of flushing all exits before enters for half-open [enter, exit) intervals, creating a phantom overlap at touching timestamps / 同一时间戳事件顺序错误：先处理 enter(+1) 再处理 exit(-1) 并逐事件统计峰值，破坏了半开区间 [enter, exit) 语义，在相接时刻制造虚假重叠。",
                "Latest-tie overwrite: uses >= instead of strict > when updating best_count, picking the latest peak window instead of the earliest on ties / 并列峰值误覆盖：比较峰值时使用 >= 而非严格 >，在平局时返回最晚窗口而非最早窗口。",
            ],
            "debug_starter_code": {
                "python": '''def find_peak_occupancy(intervals: list[list]) -> dict:
    if not intervals:
        return {"members": [], "window": []}

    events: list[tuple[int, int, str]] = []
    for name, start, end in intervals:
        events.append((start, 1, name))
        events.append((end, -1, name))
    # Sort by timestamp ascending, enter (+1) before exit (-1)
    events.sort(key=lambda e: (e[0], -e[1], e[2]))

    active: set[str] = set()
    best_count = 0
    best_members: list[str] = []
    best_window: list[int] = []

    for idx, (t, delta, name) in enumerate(events):
        if delta == 1:
            active.add(name)
        else:
            active.discard(name)
        if idx + 1 < len(events) and len(active) >= best_count:
            best_count = len(active)
            best_members = sorted(active)
            best_window = [t, events[idx + 1][0]]

    return {"members": best_members, "window": best_window}
''',
                "javascript": '''function findPeakOccupancy(intervals) {
  if (!intervals || intervals.length === 0) return { members: [], window: [] };

  const events = [];
  for (const [name, start, end] of intervals) {
    events.push([start, 1, name]);
    events.push([end, -1, name]);
  }
  events.sort((a, b) => {
    if (a[0] !== b[0]) return a[0] - b[0];
    if (a[1] !== b[1]) return b[1] - a[1];
    return a[2] < b[2] ? -1 : a[2] > b[2] ? 1 : 0;
  });

  const active = new Set();
  let bestCount = 0;
  let bestMembers = [];
  let bestWindow = [];

  for (let i = 0; i < events.length; i++) {
    const [t, delta, name] = events[i];
    if (delta === 1) {
      active.add(name);
    } else {
      active.delete(name);
    }
    if (i + 1 < events.length && active.size >= bestCount) {
      bestCount = active.size;
      bestMembers = [...active].sort();
      bestWindow = [t, events[i + 1][0]];
    }
  }

  return { members: bestMembers, window: bestWindow };
}
''',
                "typescript": '''function findPeakOccupancy(
  intervals: [string, number, number][]
): { members: string[]; window: number[] } {
  if (!intervals || intervals.length === 0) return { members: [], window: [] };

  const events: [number, number, string][] = [];
  for (const [name, start, end] of intervals) {
    events.push([start, 1, name]);
    events.push([end, -1, name]);
  }
  events.sort((a, b) => {
    if (a[0] !== b[0]) return a[0] - b[0];
    if (a[1] !== b[1]) return b[1] - a[1];
    return a[2] < b[2] ? -1 : a[2] > b[2] ? 1 : 0;
  });

  const active = new Set<string>();
  let bestCount = 0;
  let bestMembers: string[] = [];
  let bestWindow: number[] = [];

  for (let i = 0; i < events.length; i++) {
    const [t, delta, name] = events[i];
    if (delta === 1) {
      active.add(name);
    } else {
      active.delete(name);
    }
    if (i + 1 < events.length && active.size >= bestCount) {
      bestCount = active.size;
      bestMembers = [...active].sort();
      bestWindow = [t, events[i + 1][0]];
    }
  }

  return { members: bestMembers, window: bestWindow };
}
''',
            },
        },
    },

    # =========================================================================
    # 2. backend-rate-limiter-senior
    # =========================================================================
    "backend-rate-limiter-senior": {
        1: {
            "debug_task_note_en": (
                "An existing fixed-window rate limiter is pre-loaded in the editor, "
                "but it has an off-by-one quota check and leaks quota state across users. "
                "Read the code, run Sample Tests to see the failure, explain the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份固定窗口限流器的初版实现，但它存在额度边界差一与跨用户计数串用缺陷。"
                "请先读码并运行样例测试观察失败结果，口头分析根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Off-by-one quota comparison: checks cur <= limit instead of cur < limit, admitting limit + 1 requests per window bucket (and even admitting 1 request when limit == 0) / 配额判断差一错误：使用 cur <= limit 而非 cur < limit，导致每个窗口多放行 1 个请求（且在 limit == 0 时仍放行请求）。",
                "Missing per-user isolation in bucket key: keys counts only by bucket instead of (user_id, bucket), causing different users to share one global quota / 缺少按用户隔离计数：仅以 bucket 作为键而非 (user_id, bucket)，导致不同用户共用同一限流配额。",
            ],
            "debug_starter_code": {
                "python": '''def filter_fixed_window(requests: list[list], limit: int, window_sec: int) -> list[str]:
    counts: dict[int, int] = {}
    accepted: list[str] = []
    for req_id, user_id, ts in requests:
        bucket = ts // window_sec
        cur = counts.get(bucket, 0)
        if cur <= limit:
            counts[bucket] = cur + 1
            accepted.append(req_id)
    return accepted
''',
                "javascript": '''function filterFixedWindow(requests, limit, windowSec) {
  const counts = new Map();
  const accepted = [];
  for (const [reqId, userId, ts] of requests) {
    const bucket = Math.floor(ts / windowSec);
    const cur = counts.get(bucket) || 0;
    if (cur <= limit) {
      counts.set(bucket, cur + 1);
      accepted.push(reqId);
    }
  }
  return accepted;
}
''',
                "typescript": '''function filterFixedWindow(
  requests: [string, string, number][],
  limit: number,
  windowSec: number
): string[] {
  const counts = new Map<number, number>();
  const accepted: string[] = [];
  for (const [reqId, userId, ts] of requests) {
    const bucket = Math.floor(ts / windowSec);
    const cur = counts.get(bucket) ?? 0;
    if (cur <= limit) {
      counts.set(bucket, cur + 1);
      accepted.push(reqId);
    }
  }
  return accepted;
}
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "A colleague's sliding-window rate limiter is pre-loaded in the editor, "
                "but it miscomputes window expiration boundaries and pollutes state on rejected requests. "
                "Inspect the code, run Sample Tests, diagnose both issues aloud, and fix them."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份滑动窗口限流器的初版实现，但它在窗口过期边界判断与被拒请求入队处理上存在缺陷。"
                "请先读码并运行样例测试定位问题，口头解释根因后修复。"
            ),
            "debug_bugs_rubric": [
                "Off-by-one expiry boundary: uses strict q[0] < cutoff instead of q[0] <= cutoff, treating timestamps at exactly t - window_sec as still active instead of expired / 过期边界差一：使用 q[0] < cutoff 而非 q[0] <= cutoff，未将恰好在 t - window_sec 的旧记录过期清除。",
                "Pollutes sliding log with rejected requests: appends ts to the user's queue even when the request is rejected, artificially blocking later valid requests / 被拒请求污染窗口日志：请求超限被拒后仍将时间戳写入队列，导致后续合法请求被误拒。",
            ],
            "debug_starter_code": {
                "python": '''from collections import deque


def filter_sliding_window(requests: list[list], limit: int, window_sec: int) -> list[str]:
    if limit <= 0:
        return []
    logs: dict[str, deque[int]] = {}
    accepted: list[str] = []
    for req_id, user_id, ts in requests:
        q = logs.setdefault(user_id, deque())
        cutoff = ts - window_sec
        while q and q[0] < cutoff:
            q.popleft()
        if len(q) < limit:
            accepted.append(req_id)
        q.append(ts)
    return accepted
''',
                "javascript": '''function filterSlidingWindow(requests, limit, windowSec) {
  if (limit <= 0) return [];
  const logs = new Map();
  const accepted = [];
  for (const [reqId, userId, ts] of requests) {
    if (!logs.has(userId)) logs.set(userId, []);
    const q = logs.get(userId);
    const cutoff = ts - windowSec;
    while (q.length > 0 && q[0] < cutoff) {
      q.shift();
    }
    if (q.length < limit) {
      accepted.push(reqId);
    }
    q.push(ts);
  }
  return accepted;
}
''',
                "typescript": '''function filterSlidingWindow(
  requests: [string, string, number][],
  limit: number,
  windowSec: number
): string[] {
  if (limit <= 0) return [];
  const logs = new Map<string, number[]>();
  const accepted: string[] = [];
  for (const [reqId, userId, ts] of requests) {
    let q = logs.get(userId);
    if (!q) {
      q = [];
      logs.set(userId, q);
    }
    const cutoff = ts - windowSec;
    while (q.length > 0 && q[0] < cutoff) {
      q.shift();
    }
    if (q.length < limit) {
      accepted.push(reqId);
    }
    q.push(ts);
  }
  return accepted;
}
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing hierarchical (user + tenant) rate limiter is pre-loaded in the editor, "
                "but it lacks atomicity across quota checks and fails to scope user keys per tenant. "
                "Read the code, run Sample Tests, explain the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份多租户分层限流器的初版实现，但它在双层配额原子性扣减与用户键租户隔离方面存在缺陷。"
                "请先阅读代码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Non-atomic quota mutation: appends ts to the user log before checking the tenant cap, burning user quota on requests that get rejected by tenant_limit / 非原子配额更新：在校验租户配额前就向用户队列写入时间戳，导致被租户限流拒绝的请求白白消耗用户额度。",
                "Missing tenant scoping on user keys: keys user_logs by bare user_id instead of (tenant_id, user_id), causing cross-tenant collisions when two tenants share a username like 'admin' / 用户键缺少租户隔离：user_logs 仅以 user_id 为键而非 (tenant_id, user_id)，不同租户存在同名用户时会互相挤占配额。",
            ],
            "debug_starter_code": {
                "python": '''from collections import deque


def filter_hierarchical_quota(
    requests: list[list], user_limit: int, tenant_limit: int, window_sec: int
) -> list[str]:
    if user_limit <= 0 or tenant_limit <= 0:
        return []
    user_logs: dict[str, deque[int]] = {}
    tenant_logs: dict[str, deque[int]] = {}
    accepted: list[str] = []
    for req_id, tenant_id, user_id, ts in requests:
        cutoff = ts - window_sec
        uq = user_logs.setdefault(user_id, deque())
        tq = tenant_logs.setdefault(tenant_id, deque())
        while uq and uq[0] <= cutoff:
            uq.popleft()
        while tq and tq[0] <= cutoff:
            tq.popleft()
        if len(uq) >= user_limit:
            continue
        uq.append(ts)
        if len(tq) < tenant_limit:
            tq.append(ts)
            accepted.append(req_id)
    return accepted
''',
                "javascript": '''function filterHierarchicalQuota(requests, userLimit, tenantLimit, windowSec) {
  if (userLimit <= 0 || tenantLimit <= 0) return [];
  const userLogs = new Map();
  const tenantLogs = new Map();
  const accepted = [];
  for (const [reqId, tenantId, userId, ts] of requests) {
    const cutoff = ts - windowSec;
    if (!userLogs.has(userId)) userLogs.set(userId, []);
    if (!tenantLogs.has(tenantId)) tenantLogs.set(tenantId, []);
    const uq = userLogs.get(userId);
    const tq = tenantLogs.get(tenantId);
    while (uq.length && uq[0] <= cutoff) uq.shift();
    while (tq.length && tq[0] <= cutoff) tq.shift();
    if (uq.length >= userLimit) continue;
    uq.push(ts);
    if (tq.length < tenantLimit) {
      tq.push(ts);
      accepted.push(reqId);
    }
  }
  return accepted;
}
''',
                "typescript": '''function filterHierarchicalQuota(
  requests: [string, string, string, number][],
  userLimit: number,
  tenantLimit: number,
  windowSec: number
): string[] {
  if (userLimit <= 0 || tenantLimit <= 0) return [];
  const userLogs = new Map<string, number[]>();
  const tenantLogs = new Map<string, number[]>();
  const accepted: string[] = [];
  for (const [reqId, tenantId, userId, ts] of requests) {
    const cutoff = ts - windowSec;
    if (!userLogs.has(userId)) userLogs.set(userId, []);
    if (!tenantLogs.has(tenantId)) tenantLogs.set(tenantId, []);
    const uq = userLogs.get(userId)!;
    const tq = tenantLogs.get(tenantId)!;
    while (uq.length && uq[0] <= cutoff) uq.shift();
    while (tq.length && tq[0] <= cutoff) tq.shift();
    if (uq.length >= userLimit) continue;
    uq.push(ts);
    if (tq.length < tenantLimit) {
      tq.push(ts);
      accepted.push(reqId);
    }
  }
  return accepted;
}
''',
            },
        },
    },

    # =========================================================================
    # 3. backend-build-graph-junior
    # =========================================================================
    "backend-build-graph-junior": {
        1: {
            "debug_task_note_en": (
                "A colleague's dependency-graph analyzer is pre-loaded in the editor, "
                "but it drops isolated services and skips deterministic sorting. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份依赖图基础库与顶层服务识别的初版代码，但它遗漏了孤立服务且未做字母排序。"
                "请先读码并运行样例测试定位问题，口头解释原因后完成修复。"
            ),
            "debug_bugs_rubric": [
                "Drops isolated services: derives candidate nodes only from edges in dependencies instead of iterating over the full services list, omitting isolated services that belong in both base_libs and top_services / 遗漏孤立服务：仅遍历依赖边中出现的节点而非完整的 services 列表，导致无依赖也无被依赖的孤立服务从两个结果列表中丢失。",
                "Missing alphabetical sorting: returns base_libs and top_services in encounter order instead of sorting both lists alphabetically / 缺少字母序排序：返回结果未按字母升序排列。",
            ],
            "debug_starter_code": {
                "python": '''def find_base_and_top(services: list[str], dependencies: list[list[str]]) -> list[list[str]]:
    seen_in_edges: list[str] = []
    has_dep: set[str] = set()
    is_depended_on: set[str] = set()
    for svc, dep in dependencies:
        if svc not in seen_in_edges:
            seen_in_edges.append(svc)
        if dep not in seen_in_edges:
            seen_in_edges.append(dep)
        has_dep.add(svc)
        is_depended_on.add(dep)

    base_libs = [s for s in seen_in_edges if s not in has_dep]
    top_services = [s for s in seen_in_edges if s not in is_depended_on]
    return [base_libs, top_services]
''',
                "javascript": '''function findBaseAndTop(services, dependencies) {
  const seenInEdges = [];
  const hasDep = new Set();
  const isDependedOn = new Set();
  for (const [svc, dep] of dependencies) {
    if (!seenInEdges.includes(svc)) seenInEdges.push(svc);
    if (!seenInEdges.includes(dep)) seenInEdges.push(dep);
    hasDep.add(svc);
    isDependedOn.add(dep);
  }

  const baseLibs = seenInEdges.filter((s) => !hasDep.has(s));
  const topServices = seenInEdges.filter((s) => !isDependedOn.has(s));
  return [baseLibs, topServices];
}
''',
                "typescript": '''function findBaseAndTop(
  services: string[],
  dependencies: [string, string][]
): [string[], string[]] {
  const seenInEdges: string[] = [];
  const hasDep = new Set<string>();
  const isDependedOn = new Set<string>();
  for (const [svc, dep] of dependencies) {
    if (!seenInEdges.includes(svc)) seenInEdges.push(svc);
    if (!seenInEdges.includes(dep)) seenInEdges.push(dep);
    hasDep.add(svc);
    isDependedOn.add(dep);
  }

  const baseLibs = seenInEdges.filter((s) => !hasDep.has(s));
  const topServices = seenInEdges.filter((s) => !isDependedOn.has(s));
  return [baseLibs, topServices];
}
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing Kahn's topological sort implementation is pre-loaded in the editor, "
                "but it breaks alphabetical tie-breaking, double-counts duplicate edges, and misses cycle handling. "
                "Read the code, run Sample Tests, explain the defects aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份 Kahn 拓扑排序的初版实现，但它在字母序平局处理、重复边去重以及环路检测上存在缺陷。"
                "请先阅读代码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "FIFO queue instead of priority queue / min-heap: newly unlocked services are appended to the back of a FIFO queue instead of selecting the alphabetically smallest ready service next / 使用普通 FIFO 队列而非最小堆：新解锁的节点被排到队尾，未能始终优先构建字典序最小的就绪服务。",
                "Duplicate dependency edges double-counted: adjacency list uses a plain list instead of a set, inflating in-degree if the same [service, dep] pair appears twice / 未对重复依赖边去重：邻接表使用列表而非集合，重复边会导致入度被重复累加。",
                "Missing cycle check: returns the partial order instead of [] when len(order) < len(services) / 遗漏成环判断：存在依赖环时未返回空列表 []，而是返回了不完整序列。",
            ],
            "debug_starter_code": {
                "python": '''from collections import deque


def resolve_build_order(services: list[str], dependencies: list[list[str]]) -> list[str]:
    adj: dict[str, list[str]] = {s: [] for s in services}
    indeg: dict[str, int] = {s: 0 for s in services}
    for svc, dep in dependencies:
        adj[dep].append(svc)
        indeg[svc] += 1

    queue = deque(sorted(s for s in services if indeg[s] == 0))
    order: list[str] = []
    while queue:
        cur = queue.popleft()
        order.append(cur)
        for nxt in adj[cur]:
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                queue.append(nxt)
    return order
''',
                "javascript": '''function resolveBuildOrder(services, dependencies) {
  const adj = new Map(services.map((s) => [s, []]));
  const indeg = new Map(services.map((s) => [s, 0]));
  for (const [svc, dep] of dependencies) {
    adj.get(dep).push(svc);
    indeg.set(svc, indeg.get(svc) + 1);
  }

  const queue = services.filter((s) => indeg.get(s) === 0).sort();
  const order = [];
  while (queue.length > 0) {
    const cur = queue.shift();
    order.push(cur);
    for (const nxt of adj.get(cur)) {
      const nextDeg = indeg.get(nxt) - 1;
      indeg.set(nxt, nextDeg);
      if (nextDeg === 0) {
        queue.push(nxt);
      }
    }
  }
  return order;
}
''',
                "typescript": '''function resolveBuildOrder(
  services: string[],
  dependencies: [string, string][]
): string[] {
  const adj = new Map<string, string[]>(services.map((s) => [s, []]));
  const indeg = new Map<string, number>(services.map((s) => [s, 0]));
  for (const [svc, dep] of dependencies) {
    adj.get(dep)!.push(svc);
    indeg.set(svc, indeg.get(svc)! + 1);
  }

  const queue: string[] = services.filter((s) => indeg.get(s) === 0).sort();
  const order: string[] = [];
  while (queue.length > 0) {
    const cur = queue.shift()!;
    order.push(cur);
    for (const nxt of adj.get(cur)!) {
      const nextDeg = indeg.get(nxt)! - 1;
      indeg.set(nxt, nextDeg);
      if (nextDeg === 0) {
        queue.push(nxt);
      }
    }
  }
  return order;
}
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's parallel build-stage scheduler is pre-loaded in the editor, "
                "but it mixes newly unlocked dependents into the active wave and skips stage sorting and edge dedup. "
                "Read the code, run Sample Tests, diagnose the bugs aloud, and fix them."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份并行构建阶段划分的初版实现，但它将新解锁的服务混入了当前波次，且缺少阶段排序与重复边去重。"
                "请先读码并运行样例测试分析失败原因，口头说明后完成修复。"
            ),
            "debug_bugs_rubric": [
                "Mutates current wave in place instead of snapshotting waves: appends newly unlocked services directly into the active wave list, collapsing sequential stages into a single wave / 未对当前波次做快照隔离：把新解锁的服务直接追加到当前波次列表，导致多层串行阶段被错误合并到同一阶段。",
                "Missing alphabetical sort per stage and duplicate edge deduplication: stages are not sorted alphabetically and duplicate edges inflate in-degree / 缺少阶段内字母排序与重复边去重：各阶段未排序且重复依赖边会导致入度多计。",
            ],
            "debug_starter_code": {
                "python": '''def compute_parallel_stages(services: list[str], dependencies: list[list[str]]) -> list[list[str]]:
    adj: dict[str, list[str]] = {s: [] for s in services}
    indeg: dict[str, int] = {s: 0 for s in services}
    for svc, dep in dependencies:
        adj[dep].append(svc)
        indeg[svc] += 1

    current = [s for s in services if indeg[s] == 0]
    stages: list[list[str]] = []
    built = 0
    while current:
        i = 0
        while i < len(current):
            cur = current[i]
            for nxt in adj[cur]:
                indeg[nxt] -= 1
                if indeg[nxt] == 0:
                    current.append(nxt)
            i += 1
        stages.append(current)
        built += len(current)
        current = []
    return stages if built == len(services) else []
''',
                "javascript": '''function computeParallelStages(services, dependencies) {
  const adj = new Map(services.map((s) => [s, []]));
  const indeg = new Map(services.map((s) => [s, 0]));
  for (const [svc, dep] of dependencies) {
    adj.get(dep).push(svc);
    indeg.set(svc, indeg.get(svc) + 1);
  }

  let current = services.filter((s) => indeg.get(s) === 0);
  const stages = [];
  let built = 0;
  while (current.length > 0) {
    for (let i = 0; i < current.length; i++) {
      const cur = current[i];
      for (const nxt of adj.get(cur)) {
        const d = indeg.get(nxt) - 1;
        indeg.set(nxt, d);
        if (d === 0) current.push(nxt);
      }
    }
    stages.push(current);
    built += current.length;
    current = [];
  }
  return built === services.length ? stages : [];
}
''',
                "typescript": '''function computeParallelStages(
  services: string[],
  dependencies: [string, string][]
): string[][] {
  const adj = new Map<string, string[]>(services.map((s) => [s, []]));
  const indeg = new Map<string, number>(services.map((s) => [s, 0]));
  for (const [svc, dep] of dependencies) {
    adj.get(dep)!.push(svc);
    indeg.set(svc, indeg.get(svc)! + 1);
  }

  let current: string[] = services.filter((s) => indeg.get(s) === 0);
  const stages: string[][] = [];
  let built = 0;
  while (current.length > 0) {
    for (let i = 0; i < current.length; i++) {
      const cur = current[i];
      for (const nxt of adj.get(cur)!) {
        const d = indeg.get(nxt)! - 1;
        indeg.set(nxt, d);
        if (d === 0) current.push(nxt);
      }
    }
    stages.push(current);
    built += current.length;
    current = [];
  }
  return built === services.length ? stages : [];
}
''',
            },
        },
    },

    # =========================================================================
    # 4. backend-url-shortener-junior
    # =========================================================================
    "backend-url-shortener-junior": {
        1: {
            "debug_task_note_en": (
                "An existing custom-alias validator is pre-loaded in the editor, "
                "but it has normalization, in-batch deduplication, and rejected-output bugs. "
                "Read the code, run Sample Tests, explain the root causes aloud, and fix them."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份短链别名校验器的初版实现，但它在规范化比对、同批次去重与拒绝列表输出格式上存在缺陷。"
                "请先阅读代码并运行样例测试排查问题，口头解释根因后修复。"
            ),
            "debug_bugs_rubric": [
                "Unnormalized reserved/existing lookup sets: existing_aliases and reserved_words are not trimmed and lowercased before membership checks, letting mixed-case collisions like 'Admin' or '  promo-1 ' slip through / 保留词与已存在别名未规范化：未对 existing_aliases 和 reserved_words 做去空格和小写转换，导致大小写不同的冲突项被误放行。",
                "Missing in-batch duplicate tracking: newly accepted normalized aliases are not added to the seen set, so duplicate requests later in the same batch are accepted twice / 遗漏同批次去重：新接受的别名未及时加入 seen 集合，同批后续重复别名会被再次接受。",
                "Pushes normalized string into rejected: rejected must preserve the original unmodified request string, not the normalized lowercase form / 拒绝列表误存规范化字符串：rejected 应保留原始输入字符串而非 trim/lowercase 后的结果。",
            ],
            "debug_starter_code": {
                "python": r'''import re

_ALIAS_RE = re.compile(r"^[a-z0-9](?:[a-z0-9-]{1,14}[a-z0-9])$")


def validate_aliases(
    requests: list[str],
    existing_aliases: list[str],
    reserved_words: list[str],
) -> dict[str, list[str]]:
    reserved = set(reserved_words)
    seen = set(existing_aliases)
    accepted: list[str] = []
    rejected: list[str] = []

    for raw in requests:
        norm = raw.strip().lower()
        if not _ALIAS_RE.match(norm) or norm in reserved or norm in seen:
            rejected.append(norm)
            continue
        accepted.append(norm)

    return {"accepted": accepted, "rejected": rejected}
''',
                "javascript": r'''function validateAliases(requests, existingAliases, reservedWords) {
  const aliasRe = /^[a-z0-9][a-z0-9-]{1,14}[a-z0-9]$/;
  const reserved = new Set(reservedWords);
  const seen = new Set(existingAliases);
  const accepted = [];
  const rejected = [];

  for (const raw of requests) {
    const norm = raw.trim().toLowerCase();
    if (!aliasRe.test(norm) || reserved.has(norm) || seen.has(norm)) {
      rejected.push(norm);
      continue;
    }
    accepted.push(norm);
  }

  return { accepted, rejected };
}
''',
                "typescript": r'''function validateAliases(
  requests: string[],
  existingAliases: string[],
  reservedWords: string[]
): { accepted: string[]; rejected: string[] } {
  const aliasRe = /^[a-z0-9][a-z0-9-]{1,14}[a-z0-9]$/;
  const reserved = new Set<string>(reservedWords);
  const seen = new Set<string>(existingAliases);
  const accepted: string[] = [];
  const rejected: string[] = [];

  for (const raw of requests) {
    const norm = raw.trim().toLowerCase();
    if (!aliasRe.test(norm) || reserved.has(norm) || seen.has(norm)) {
      rejected.push(norm);
      continue;
    }
    accepted.push(norm);
  }

  return { accepted, rejected };
}
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "A colleague's top-K link analytics function is pre-loaded in the editor, "
                "but it misses case normalization, tie-breaking, and non-positive k guards. "
                "Read the code, run Sample Tests, diagnose the failures aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份 Top-K 热门短链统计的初版代码，但它缺少短码大小写归一化、平局字典序排序与 k <= 0 防护。"
                "请先读码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Missing code normalization: counts raw ev['code'] without trim/lowercase, splitting mixed-case clicks like 'docs' and 'DOCS' into separate counters / 缺少短码归一化：未对 code 做去空格和小写处理，导致 'docs' 与 'DOCS' 被拆分计数。",
                "Missing alphabetical tie-breaker: sorts only by click count descending without sorting tied codes in ascending ASCII order / 缺少平局字典序排序：仅按点击数降序排列，点击数相同时未按短码升序稳定排序。",
                "Missing k <= 0 guard: fails to return [] early when k <= 0 / 遗漏 k <= 0 防护：未对非正数 k 提前返回空列表。",
            ],
            "debug_starter_code": {
                "python": '''def top_k_links(click_events: list[dict], k: int) -> list[list]:
    counts: dict[str, int] = {}
    for ev in click_events:
        if ev.get("is_bot"):
            continue
        code = ev["code"]
        counts[code] = counts.get(code, 0) + 1
    ranked = sorted(counts.items(), key=lambda item: -item[1])
    return [[code, cnt] for code, cnt in ranked[:k]]
''',
                "javascript": '''function topKLinks(clickEvents, k) {
  const counts = new Map();
  for (const ev of clickEvents) {
    if (ev.is_bot) continue;
    const code = ev.code;
    counts.set(code, (counts.get(code) || 0) + 1);
  }
  const ranked = Array.from(counts.entries()).sort((a, b) => b[1] - a[1]);
  return ranked.slice(0, k);
}
''',
                "typescript": '''function topKLinks(
  clickEvents: Array<{ code: string; is_bot: boolean }>,
  k: number
): Array<[string, number]> {
  const counts = new Map<string, number>();
  for (const ev of clickEvents) {
    if (ev.is_bot) continue;
    const code = ev.code;
    counts.set(code, (counts.get(code) || 0) + 1);
  }
  const ranked: Array<[string, number]> = Array.from(counts.entries()).sort(
    (a, b) => b[1] - a[1]
  );
  return ranked.slice(0, k);
}
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing unique-click cooldown counter is pre-loaded in the editor, "
                "but it has subtle bugs around event ordering, cooldown resets, and boundary comparisons. "
                "Read the code, run Sample Tests, explain the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份带冷却期去重的独立点击统计初版代码，但它在事件排序、冷却时间重置以及边界比较上存在隐蔽缺陷。"
                "请先读码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Resets cooldown on ignored clicks: updates last_counted[key] = ts even when a click is rejected inside the cooldown window, sliding the cooldown forward indefinitely / 被忽略的点击误重置冷却期：在冷却期内被忽略的点击也更新了 last_counted[key]，导致后续到期点击被误拒。",
                "Missing timestamp sort: processes click events in raw input order instead of sorting non-bot events by timestamp ascending first / 遗漏按时间戳升序排序：直接按原始输入顺序遍历事件，乱序日志会导致差值为负而被错误跳过。",
                "Off-by-one cooldown boundary: uses strict > instead of >= (ts - last_counted[key] >= cooldown_sec), wrongly ignoring clicks at the exact cooldown expiration timestamp / 冷却期边界差一：使用严格 > 而非 >=，恰好满冷却秒数的点击被错误忽略。",
            ],
            "debug_starter_code": {
                "python": '''def count_unique_clicks(click_events: list[dict], cooldown_sec: int) -> dict[str, int]:
    last_counted: dict[tuple[str, str], int] = {}
    counts: dict[str, int] = {}

    for ev in click_events:
        if ev.get("is_bot"):
            continue
        ts = int(ev["timestamp"])
        user_id = ev["user_id"]
        code = ev["code"].strip().lower()
        key = (user_id, code)
        if key not in last_counted or ts - last_counted[key] > cooldown_sec:
            counts[code] = counts.get(code, 0) + 1
        last_counted[key] = ts

    return counts
''',
                "javascript": '''function countUniqueClicks(clickEvents, cooldownSec) {
  const lastCounted = new Map();
  const counts = {};

  for (const ev of clickEvents) {
    if (ev.is_bot) continue;
    const ts = ev.timestamp;
    const userId = ev.user_id;
    const code = ev.code.trim().toLowerCase();
    const key = userId + "::" + code;
    if (!lastCounted.has(key) || ts - lastCounted.get(key) > cooldownSec) {
      counts[code] = (counts[code] || 0) + 1;
    }
    lastCounted.set(key, ts);
  }

  return counts;
}
''',
                "typescript": '''function countUniqueClicks(
  clickEvents: Array<{ code: string; user_id: string; timestamp: number; is_bot: boolean }>,
  cooldownSec: number
): Record<string, number> {
  const lastCounted = new Map<string, number>();
  const counts: Record<string, number> = {};

  for (const ev of clickEvents) {
    if (ev.is_bot) continue;
    const ts = ev.timestamp;
    const userId = ev.user_id;
    const code = ev.code.trim().toLowerCase();
    const key = userId + "::" + code;
    const prev = lastCounted.get(key);
    if (prev === undefined || ts - prev > cooldownSec) {
      counts[code] = (counts[code] || 0) + 1;
    }
    lastCounted.set(key, ts);
  }

  return counts;
}
''',
            },
        },
    },

    # =========================================================================
    # 5. backend-shopping-cart-junior
    # =========================================================================
    "backend-shopping-cart-junior": {
        1: {
            "debug_task_note_en": (
                "A colleague's cart subtotal calculator is pre-loaded in the editor, "
                "but it mishandles negative item quantities and zero-priced promotional SKUs. "
                "Read the code, run Sample Tests, explain the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份购物车小计计算的初版代码，但它在负数商品数量与 0 元赠品处理上存在缺陷。"
                "请先读码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Only skips qty == 0 instead of qty <= 0: negative quantities are added into merged_items and subtract from earlier positive quantities instead of being ignored / 仅跳过 qty == 0 而非 qty <= 0：负数数量会从同 SKU 之前的正数量中被错误扣减，而非直接忽略。",
                "Drops zero-priced promotional items: skips SKUs whose price_cents <= 0, omitting valid free items from merged_items and total_units / 误丢弃 0 元赠品：跳过 price_cents <= 0 的商品，导致合法赠品未计入 merged_items 与 total_units。",
            ],
            "debug_starter_code": {
                "python": '''def compute_cart_subtotal(catalog: dict[str, dict], cart_items: list[dict]) -> dict:
    merged_items: dict[str, int] = {}
    for item in cart_items:
        sku = item["sku"]
        qty = int(item["qty"])
        if sku not in catalog or qty == 0:
            continue
        if int(catalog[sku]["price_cents"]) <= 0:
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
''',
                "javascript": '''function computeCartSubtotal(catalog, cartItems) {
  const mergedItems = {};
  for (const item of cartItems) {
    const sku = item.sku;
    const qty = item.qty;
    if (!Object.prototype.hasOwnProperty.call(catalog, sku) || qty === 0) {
      continue;
    }
    if (catalog[sku].price_cents <= 0) {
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
''',
                "typescript": '''function computeCartSubtotal(
  catalog: Record<string, { price_cents: number; category: string }>,
  cartItems: Array<{ sku: string; qty: number }>
): { merged_items: Record<string, number>; total_units: number; subtotal_cents: number } {
  const mergedItems: Record<string, number> = {};
  for (const item of cartItems) {
    const sku = item.sku;
    const qty = item.qty;
    if (!Object.prototype.hasOwnProperty.call(catalog, sku) || qty === 0) {
      continue;
    }
    if (catalog[sku].price_cents <= 0) {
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
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing coupon-application function is pre-loaded in the editor, "
                "but it miscomputes minimum-spend eligibility and fixed-discount capping when excluded categories are present. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份优惠券核销的初版实现，但它在存在排除品类时误算了满减门槛和固定折扣上限。"
                "请先阅读代码并运行样例测试定位问题，口头解释根因后修复。"
            ),
            "debug_bugs_rubric": [
                "Checks min_spend against total subtotal_cents instead of eligible_subtotal_cents (and lacks eligible_subtotal_cents == 0 guard): excluded items such as gift cards can wrongly unlock a coupon / 满减门槛误用总小计而非符合条件的小计（且缺少 eligible_subtotal_cents == 0 校验），排除品类可能错误触发优惠券生效。",
                "Caps fixed discount at total subtotal_cents instead of eligible_subtotal_cents: allows a fixed-amount coupon to discount excluded items / 固定金额折扣上限误取总小计而非符合条件的小计，导致折扣溢价抵扣到排除品类。",
            ],
            "debug_starter_code": {
                "python": '''def apply_coupon(catalog: dict[str, dict], cart_items: list[dict], coupon: dict) -> dict:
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
    if subtotal_cents < min_spend:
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
        discount_cents = min(value, subtotal_cents)
    else:
        discount_cents = 0

    return {
        "applied": True,
        "subtotal_cents": subtotal_cents,
        "eligible_subtotal_cents": eligible_subtotal_cents,
        "discount_cents": discount_cents,
        "final_subtotal_cents": subtotal_cents - discount_cents,
    }
''',
                "javascript": '''function applyCoupon(catalog, cartItems, coupon) {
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
  if (subtotalCents < minSpend) {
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
    discountCents = Math.min(coupon.value, subtotalCents);
  }

  return {
    applied: true,
    subtotal_cents: subtotalCents,
    eligible_subtotal_cents: eligibleSubtotalCents,
    discount_cents: discountCents,
    final_subtotal_cents: subtotalCents - discountCents,
  };
}
''',
                "typescript": '''function applyCoupon(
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
  if (subtotalCents < minSpend) {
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
    discountCents = Math.min(coupon.value, subtotalCents);
  }

  return {
    applied: true,
    subtotal_cents: subtotalCents,
    eligible_subtotal_cents: eligibleSubtotalCents,
    discount_cents: discountCents,
    final_subtotal_cents: subtotalCents - discountCents,
  };
}
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's best-coupon optimizer is pre-loaded in the editor, "
                "but it checks free-shipping eligibility against the wrong subtotal and mishandles empty carts. "
                "Read the code, run Sample Tests, diagnose the defects aloud, and fix them."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份最优优惠券选择的初版实现，但它在包邮门槛判断依据与空购物车运费处理上存在缺陷。"
                "请先读码并运行样例测试定位失败原因，口头解释后再修复。"
            ),
            "debug_bugs_rubric": [
                "Evaluates free shipping on pre-discount subtotal_cents instead of post-discount (subtotal_cents - discount): fails to detect when a small coupon drops the order below the free-shipping threshold and increases total payable / 误按折前小计判断包邮：应使用折后金额 subtotal_cents - discount 判断是否达标，导致使订单失去包邮资格的小额券被误选。",
                "Missing empty-cart zero-shipping guard: when subtotal_cents == 0, still charges shipping_fee_cents instead of returning 0 shipping / 遗漏空购物车免运费处理：当有效商品小计为 0 时错误地收取了基础运费。",
            ],
            "debug_starter_code": {
                "python": '''def pick_best_coupon(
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

    threshold = int(shipping_config["free_shipping_threshold_cents"])
    ship_fee = int(shipping_config["shipping_fee_cents"])

    def calc_shipping(amount: int) -> int:
        return 0 if amount >= threshold else ship_fee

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
        shipping = calc_shipping(subtotal_cents)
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
''',
                "javascript": '''function pickBestCoupon(catalog, cartItems, coupons, shippingConfig) {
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

  const threshold = shippingConfig.free_shipping_threshold_cents;
  const shipFee = shippingConfig.shipping_fee_cents;
  const calcShipping = (amount) => (amount >= threshold ? 0 : shipFee);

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
    const shipping = calcShipping(subtotalCents);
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
''',
                "typescript": '''function pickBestCoupon(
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

  const threshold = shippingConfig.free_shipping_threshold_cents;
  const shipFee = shippingConfig.shipping_fee_cents;
  const calcShipping = (amount: number): number => (amount >= threshold ? 0 : shipFee);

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
    const shipping = calcShipping(subtotalCents);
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
''',
            },
        },
    },

    # =========================================================================
    # 6. backend-meeting-rooms-junior
    # =========================================================================
    "backend-meeting-rooms-junior": {
        1: {
            "debug_task_note_en": (
                "An existing meeting-conflict detector is pre-loaded in the editor, "
                "but it misses non-adjacent overlapping bookings and emits unsorted ID pairs. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份会议冲突检测的初版代码，但它漏检了非相邻的长跨度重叠预订，且未对冲突对内部 ID 排序。"
                "请先读码并运行样例测试分析失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Only checks adjacent sorted bookings (ordered[i] vs ordered[i + 1]): misses overlaps when a long meeting spans across multiple later meetings / 仅比较排序后的相邻会议：当长会议跨越多场后续会议时，会漏报非相邻的重叠冲突对。",
                "Does not normalize pair order [min_id, max_id]: appends [a.id, b.id] directly without sorting the two IDs inside each conflict pair / 冲突对内部未按字典序排列：直接输出 [a.id, b.id] 而非 [min_id, max_id]。",
            ],
            "debug_starter_code": {
                "python": '''def find_conflicts(bookings: list[dict]) -> list[list[str]]:
    ordered = sorted(bookings, key=lambda b: (b["start"], b["end"], b["id"]))
    conflicts: list[list[str]] = []
    for i in range(len(ordered) - 1):
        a = ordered[i]
        b = ordered[i + 1]
        if b["start"] < a["end"]:
            conflicts.append([a["id"], b["id"]])
    conflicts.sort()
    return conflicts
''',
                "javascript": '''function findConflicts(bookings) {
  const ordered = bookings.slice().sort((a, b) => {
    if (a.start !== b.start) return a.start - b.start;
    if (a.end !== b.end) return a.end - b.end;
    return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
  });

  const conflicts = [];
  for (let i = 0; i + 1 < ordered.length; i++) {
    const a = ordered[i];
    const b = ordered[i + 1];
    if (b.start < a.end) {
      conflicts.push([a.id, b.id]);
    }
  }

  conflicts.sort((p1, p2) => {
    if (p1[0] !== p2[0]) return p1[0] < p2[0] ? -1 : 1;
    return p1[1] < p2[1] ? -1 : p1[1] > p2[1] ? 1 : 0;
  });
  return conflicts;
}
''',
                "typescript": '''function findConflicts(
  bookings: Array<{ id: string; start: number; end: number }>
): Array<[string, string]> {
  const ordered = bookings.slice().sort((a, b) => {
    if (a.start !== b.start) return a.start - b.start;
    if (a.end !== b.end) return a.end - b.end;
    return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
  });

  const conflicts: Array<[string, string]> = [];
  for (let i = 0; i + 1 < ordered.length; i++) {
    const a = ordered[i];
    const b = ordered[i + 1];
    if (b.start < a.end) {
      conflicts.push([a.id, b.id]);
    }
  }

  conflicts.sort((p1, p2) => {
    if (p1[0] !== p2[0]) return p1[0] < p2[0] ? -1 : 1;
    return p1[1] < p2[1] ? -1 : p1[1] > p2[1] ? 1 : 0;
  });
  return conflicts;
}
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "A colleague's free-slot finder is pre-loaded in the editor, "
                "but it drops bookings that partially cross work-hour boundaries and mishandles exact minimum durations. "
                "Read the code, run Sample Tests, explain the bugs aloud, and fix them."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份空闲时段查找的初版实现，但它直接丢弃了部分跨越工作时段边界的会议，且对最小时长边界判断差一。"
                "请先读码并运行样例测试定位问题，口头解释后再修复。"
            ),
            "debug_bugs_rubric": [
                "Drops partially overlapping bookings instead of clipping them: requires b.start >= work_start and b.end <= work_end rather than clamping to [work_start, work_end] / 丢弃跨边界预订而非裁剪：要求会议完全落在工作时间内，未对早于 work_start 或晚于 work_end 的部分重叠会议做边界裁剪。",
                "Strict > instead of >= for min_duration: excludes free gaps whose duration equals min_duration exactly / 最小时长边界差一：使用严格 > 而非 >=，导致时长恰好等于 min_duration 的空闲时段被错误过滤。",
            ],
            "debug_starter_code": {
                "python": '''def find_free_slots(
    bookings: list[dict],
    work_start: int,
    work_end: int,
    min_duration: int,
) -> list[list[int]]:
    if work_end - work_start < min_duration:
        return []

    in_window: list[tuple[int, int]] = []
    for b in bookings:
        s = int(b["start"])
        e = int(b["end"])
        if s >= work_start and e <= work_end and s < e:
            in_window.append((s, e))

    in_window.sort()
    merged: list[list[int]] = []
    for s, e in in_window:
        if not merged or s > merged[-1][1]:
            merged.append([s, e])
        elif e > merged[-1][1]:
            merged[-1][1] = e

    free_slots: list[list[int]] = []
    cursor = work_start
    for s, e in merged:
        if s - cursor > min_duration:
            free_slots.append([cursor, s])
        cursor = e
    if work_end - cursor > min_duration:
        free_slots.append([cursor, work_end])

    return free_slots
''',
                "javascript": '''function findFreeSlots(bookings, workStart, workEnd, minDuration) {
  if (workEnd - workStart < minDuration) return [];

  const inWindow = [];
  for (const b of bookings) {
    if (b.start >= workStart && b.end <= workEnd && b.start < b.end) {
      inWindow.push([b.start, b.end]);
    }
  }

  inWindow.sort((a, b) => (a[0] !== b[0] ? a[0] - b[0] : a[1] - b[1]));
  const merged = [];
  for (const [s, e] of inWindow) {
    if (merged.length === 0 || s > merged[merged.length - 1][1]) {
      merged.push([s, e]);
    } else if (e > merged[merged.length - 1][1]) {
      merged[merged.length - 1][1] = e;
    }
  }

  const freeSlots = [];
  let cursor = workStart;
  for (const [s, e] of merged) {
    if (s - cursor > minDuration) {
      freeSlots.push([cursor, s]);
    }
    cursor = e;
  }
  if (workEnd - cursor > minDuration) {
    freeSlots.push([cursor, workEnd]);
  }

  return freeSlots;
}
''',
                "typescript": '''function findFreeSlots(
  bookings: Array<{ id: string; start: number; end: number }>,
  workStart: number,
  workEnd: number,
  minDuration: number
): Array<[number, number]> {
  if (workEnd - workStart < minDuration) return [];

  const inWindow: Array<[number, number]> = [];
  for (const b of bookings) {
    if (b.start >= workStart && b.end <= workEnd && b.start < b.end) {
      inWindow.push([b.start, b.end]);
    }
  }

  inWindow.sort((a, b) => (a[0] !== b[0] ? a[0] - b[0] : a[1] - b[1]));
  const merged: Array<[number, number]> = [];
  for (const [s, e] of inWindow) {
    if (merged.length === 0 || s > merged[merged.length - 1][1]) {
      merged.push([s, e]);
    } else if (e > merged[merged.length - 1][1]) {
      merged[merged.length - 1][1] = e;
    }
  }

  const freeSlots: Array<[number, number]> = [];
  let cursor = workStart;
  for (const [s, e] of merged) {
    if (s - cursor > minDuration) {
      freeSlots.push([cursor, s]);
    }
    cursor = e;
  }
  if (workEnd - cursor > minDuration) {
    freeSlots.push([cursor, workEnd]);
  }

  return freeSlots;
}
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing meeting-room allocator is pre-loaded in the editor, "
                "but it reuses the earliest-ending room instead of the lowest available room number and omits the booking-ID tie-breaker. "
                "Read the code, run Sample Tests, explain the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份会议室分配的初版实现，但它在多个房间同时可用时错误地复用了最早结束的房间而非编号最小的房间，且排序缺少会议 ID 兜底。"
                "请先读码并运行样例测试分析失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Reuses earliest-ending room instead of lowest room number: when multiple rooms finish at or before booking.start (e.g. room 2 ends at 9, room 1 ends at 10, next meeting starts at 10), assigns room 2 instead of lowest-numbered room 1 / 复用最早结束房间而非最小编号房间：当多个房间在当前会议开始前都已释放时，应分配编号最小的可用房间而非结束时间最早的房间。",
                "Missing id tie-breaker in booking sort: sorts only by (start, end) without breaking ties by booking id ascending / 预订排序缺少 id 兜底：当 start 和 end 均相同时未按 booking.id 字典序稳定排序。",
            ],
            "debug_starter_code": {
                "python": '''import heapq


def allocate_rooms(bookings: list[dict]) -> dict[str, int]:
    ordered = sorted(bookings, key=lambda b: (b["start"], b["end"]))
    active: list[tuple[int, int]] = []  # (end_time, room_num)
    next_room = 1
    assignments: dict[str, int] = {}

    for b in ordered:
        start = int(b["start"])
        end = int(b["end"])
        if active and active[0][0] <= start:
            _, room = heapq.heappop(active)
        else:
            room = next_room
            next_room += 1
        heapq.heappush(active, (end, room))
        assignments[b["id"]] = room

    return assignments
''',
                "javascript": '''function allocateRooms(bookings) {
  const ordered = bookings.slice().sort((a, b) => {
    if (a.start !== b.start) return a.start - b.start;
    return a.end - b.end;
  });

  const roomEndTimes = [];
  const assignments = {};

  for (const b of ordered) {
    let chosenRoom = -1;
    let earliestEnd = Infinity;
    for (let i = 0; i < roomEndTimes.length; i++) {
      if (roomEndTimes[i] <= b.start && roomEndTimes[i] < earliestEnd) {
        earliestEnd = roomEndTimes[i];
        chosenRoom = i;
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
''',
                "typescript": '''function allocateRooms(
  bookings: Array<{ id: string; start: number; end: number }>
): Record<string, number> {
  const ordered = bookings.slice().sort((a, b) => {
    if (a.start !== b.start) return a.start - b.start;
    return a.end - b.end;
  });

  const roomEndTimes: number[] = [];
  const assignments: Record<string, number> = {};

  for (const b of ordered) {
    let chosenRoom = -1;
    let earliestEnd = Infinity;
    for (let i = 0; i < roomEndTimes.length; i++) {
      if (roomEndTimes[i] <= b.start && roomEndTimes[i] < earliestEnd) {
        earliestEnd = roomEndTimes[i];
        chosenRoom = i;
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
''',
            },
        },
    },

    # =========================================================================
    # 7. backend-support-tickets-junior
    # =========================================================================
    "backend-support-tickets-junior": {
        1: {
            "debug_task_note_en": (
                "A colleague's ticket-prioritization function is pre-loaded in the editor, "
                "but it filters statuses too narrowly and omits the final tie-breaker in sorting. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份工单优先级排序的初版代码，但它的状态过滤过于严格且排序缺少工单 ID 平局兜底。"
                "请先读码并运行样例测试定位失败原因，口头解释后再修复。"
            ),
            "debug_bugs_rubric": [
                "Filters status == 'open' instead of status != 'closed': mistakenly drops active 'pending' and 'in_progress' tickets / 状态过滤过严：仅保留 status == 'open' 而非排除 'closed'，误删了 'pending' 和 'in_progress' 等活跃工单。",
                "Missing ticket_id tie-breaker: sorts only by (priority_rank, created_at), failing to break timestamp ties in ascending ASCII ticket_id order / 缺少 ticket_id 兜底排序：当优先级和创建时间均相同时未按 ticket_id 升序排列。",
            ],
            "debug_starter_code": {
                "python": '''def prioritize_tickets(tickets: list[dict]) -> list[str]:
    rank = {"P0": 0, "P1": 1, "P2": 2, "P3": 3}
    active = [t for t in tickets if t.get("status") == "open"]
    active.sort(key=lambda t: (rank[t["priority"]], int(t["created_at"])))
    return [t["ticket_id"] for t in active]
''',
                "javascript": '''function prioritizeTickets(tickets) {
  const rank = { P0: 0, P1: 1, P2: 2, P3: 3 };
  const active = tickets.filter((t) => t.status === "open");
  active.sort((a, b) => {
    const rDiff = rank[a.priority] - rank[b.priority];
    if (rDiff !== 0) return rDiff;
    return a.created_at - b.created_at;
  });
  return active.map((t) => t.ticket_id);
}
''',
                "typescript": '''function prioritizeTickets(
  tickets: Array<{ ticket_id: string; priority: string; created_at: number; status: string }>
): string[] {
  const rank: Record<string, number> = { P0: 0, P1: 1, P2: 2, P3: 3 };
  const active = tickets.filter((t) => t.status === "open");
  active.sort((a, b) => {
    const rDiff = rank[a.priority] - rank[b.priority];
    if (rDiff !== 0) return rDiff;
    return a.created_at - b.created_at;
  });
  return active.map((t) => t.ticket_id);
}
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing SLA-breach tracker is pre-loaded in the editor, "
                "but it has an off-by-one threshold check, missing zero-count tiers, and a falsy-zero timestamp bug. "
                "Read the code, run Sample Tests, explain the defects aloud, and fix them."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份 SLA 违约监控的初版实现，但它在超时边界比较、零违约等级初始化以及 resolved_at == 0 判空上存在缺陷。"
                "请先读码并运行样例测试分析失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Off-by-one breach check: uses elapsed >= sla_limits[priority] instead of strict >, falsely flagging tickets resolved right at the SLA limit / 超时边界差一：使用 >= 而非严格 >，将耗时恰好等于 SLA 上限的工单误判为违约。",
                "Missing zero-count initialization in breach_counts: omits priority tiers from sla_limits that had zero breaches / 缺少零违约等级初始化：breach_counts 未为 sla_limits 中的所有等级预置 0 计数。",
                "Truthiness check on resolved_at: checks `if resolved_at:` instead of explicit None/null check, breaking when resolved_at == 0 / resolved_at 判空误用布尔真值：当 resolved_at 为 0 时会被错误当作未解决而改用 now。",
            ],
            "debug_starter_code": {
                "python": '''def track_sla_breaches(
    tickets: list[dict],
    sla_limits: dict[str, int],
    now: int,
) -> dict:
    breach_counts: dict[str, int] = {}
    breached_ids: list[str] = []

    for t in tickets:
        priority = t["priority"]
        resolved_at = t.get("resolved_at")
        end_time = int(resolved_at) if resolved_at else int(now)
        elapsed = end_time - int(t["created_at"])
        if elapsed >= int(sla_limits[priority]):
            breached_ids.append(t["ticket_id"])
            breach_counts[priority] = breach_counts.get(priority, 0) + 1

    breached_ids.sort()
    return {
        "breached_ids": breached_ids,
        "breach_counts": breach_counts,
    }
''',
                "javascript": '''function trackSlaBreaches(tickets, slaLimits, now) {
  const breachCounts = {};
  const breachedIds = [];

  for (const t of tickets) {
    const endTime = t.resolved_at ? t.resolved_at : now;
    const elapsed = endTime - t.created_at;
    if (elapsed >= slaLimits[t.priority]) {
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
''',
                "typescript": '''function trackSlaBreaches(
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
  const breachedIds: string[] = [];

  for (const t of tickets) {
    const endTime = t.resolved_at ? t.resolved_at : now;
    const elapsed = endTime - t.created_at;
    if (elapsed >= slaLimits[t.priority]) {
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
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's skill-based ticket router is pre-loaded in the editor, "
                "but it routes pending tickets in arrival order instead of priority order and misses alphabetical agent tie-breaking. "
                "Read the code, run Sample Tests, diagnose the issues aloud, and fix them."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份按技能路由工单的初版实现，但它未在分配前按优先级排序待处理工单，且同负载客服缺少姓名字典序兜底。"
                "请先阅读代码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Does not sort pending tickets before routing: routes in raw input order instead of (priority_rank, created_at, ticket_id), letting low-priority tickets consume scarce agent capacity first / 派单前未对待处理工单排序：直接按输入顺序分配，导致低优先级工单先占满客服配额。",
                "Missing alphabetical agent name tie-breaker: only replaces best_agent when agent.load < best_agent.load, breaking ties by input array position instead of lexicographically smallest agent name / 客服同负载缺少姓名排序兜底：仅在负载严格更低时替换候选客服，负载相同时未选择姓名字典序更小的客服。",
            ],
            "debug_starter_code": {
                "python": '''def route_tickets(tickets: list[dict], agents: list[dict]) -> dict[str, str | None]:
    pending = [t for t in tickets if t.get("status") == "pending"]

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
            if best_agent is None or agent["load"] < best_agent["load"]:
                best_agent = agent

        if best_agent is None:
            assignments[t["ticket_id"]] = None
        else:
            best_agent["load"] += 1
            assignments[t["ticket_id"]] = best_agent["name"]

    return assignments
''',
                "javascript": '''function routeTickets(tickets, agents) {
  const pending = tickets.filter((t) => t.status === "pending");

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
      if (best === null || agent.load < best.load) {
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
''',
                "typescript": '''function routeTickets(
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
  const pending = tickets.filter((t) => t.status === "pending");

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
      if (best === null || agent.load < best.load) {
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
''',
            },
        },
    },

    # =========================================================================
    # 8. backend-order-ledger-mid
    # =========================================================================
    "backend-order-ledger-mid": {
        1: {
            "debug_task_note_en": (
                "An existing merchant-ledger aggregator is pre-loaded in the editor, "
                "but it has subtle bugs with failed-event idempotency keys and VOID transactions. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份商户账本聚合的初版代码，但它在失败事件幂等键记录与 VOID 零余额商户处理上存在缺陷。"
                "请先阅读代码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Records idempotency_key only AFTER filtering status == 'SUCCEEDED': a FAILED/PENDING first occurrence is not recorded in seen_keys, allowing a duplicate retry with the same key to be wrongly applied / 幂等键记录时机错误：仅在 status == 'SUCCEEDED' 之后才写入 seen_keys，导致先 FAILED 后重试的同幂等键事件被错误入账。",
                "Skips VOID events without initializing merchant balance to 0: merchants whose only succeeded activity is a VOID transaction are omitted from the result / 忽略 VOID 事件未初始化商户余额：仅发生 VOID 成功事件的商户未被纳入返回字典（应显示为 0）。",
            ],
            "debug_starter_code": {
                "python": '''def aggregate_merchant_balances(events: list[dict]) -> dict[str, int]:
    seen_keys: set[str] = set()
    balances: dict[str, int] = {}
    for ev in events:
        if ev.get("status") != "SUCCEEDED":
            continue
        key = ev["idempotency_key"]
        if key in seen_keys:
            continue
        seen_keys.add(key)
        mid = ev["merchant_id"]
        amt = int(ev["amount_cents"])
        ev_type = ev["type"]
        if ev_type == "CHARGE":
            balances[mid] = balances.get(mid, 0) + amt
        elif ev_type == "REFUND":
            balances[mid] = balances.get(mid, 0) - amt
    return balances
''',
                "javascript": '''function aggregateMerchantBalances(events) {
  const seenKeys = new Set();
  const balances = {};
  for (const ev of events) {
    if (ev.status !== "SUCCEEDED") continue;
    const key = ev.idempotency_key;
    if (seenKeys.has(key)) continue;
    seenKeys.add(key);
    const mid = ev.merchant_id;
    const amt = ev.amount_cents;
    if (ev.type === "CHARGE") {
      balances[mid] = (balances[mid] || 0) + amt;
    } else if (ev.type === "REFUND") {
      balances[mid] = (balances[mid] || 0) - amt;
    }
  }
  return balances;
}
''',
                "typescript": '''function aggregateMerchantBalances(events: Array<Record<string, any>>): Record<string, number> {
  const seenKeys = new Set<string>();
  const balances: Record<string, number> = {};
  for (const ev of events) {
    if (ev.status !== "SUCCEEDED") continue;
    const key: string = ev.idempotency_key;
    if (seenKeys.has(key)) continue;
    seenKeys.add(key);
    const mid: string = ev.merchant_id;
    const amt: number = ev.amount_cents;
    if (ev.type === "CHARGE") {
      balances[mid] = (balances[mid] || 0) + amt;
    } else if (ev.type === "REFUND") {
      balances[mid] = (balances[mid] || 0) - amt;
    }
  }
  return balances;
}
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "A colleague's payout reconciliation function is pre-loaded in the editor, "
                "but it applies exception-category precedence in the wrong order and forgets to sort output IDs. "
                "Read the code, run Sample Tests, explain the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份打款对账的初版实现，但它的异常分类优先级顺序有误，且遗漏了输出列表的字典序排序。"
                "请先读码并运行样例测试排查问题，口头解释后再修复。"
            ),
            "debug_bugs_rubric": [
                "Wrong exception precedence: checks `pid not in internal_map` (unmatched_in_bank) before `len(b_list) >= 2` (duplicate_in_bank), misclassifying duplicated unknown bank payouts as unmatched_in_bank / 异常优先级顺序错误：先判断 unmatched_in_bank 再判断 duplicate_in_bank，导致银行侧重复出现的未知打款被错误归类。",
                "Unsorted output lists: iterates keys without sorting all_ids lexicographically / 输出列表未排序：未按 ASCII 字典序对所有 payout_id 排序。",
            ],
            "debug_starter_code": {
                "python": '''def reconcile_ledger(internal_payouts: list[dict], bank_statements: list[dict]) -> dict[str, list[str]]:
    internal_map: dict[str, int] = {p["payout_id"]: int(p["amount_cents"]) for p in internal_payouts}
    bank_groups: dict[str, list[int]] = {}
    for row in bank_statements:
        pid = row["payout_id"]
        bank_groups.setdefault(pid, []).append(int(row["amount_cents"]))

    missing_in_bank: list[str] = []
    unmatched_in_bank: list[str] = []
    amount_mismatch: list[str] = []
    duplicate_in_bank: list[str] = []

    all_ids: list[str] = list(internal_map.keys())
    for pid in bank_groups:
        if pid not in internal_map:
            all_ids.append(pid)

    for pid in all_ids:
        b_list = bank_groups.get(pid, [])
        if len(b_list) == 0:
            missing_in_bank.append(pid)
        elif pid not in internal_map:
            unmatched_in_bank.append(pid)
        elif len(b_list) >= 2:
            duplicate_in_bank.append(pid)
        elif internal_map[pid] != b_list[0]:
            amount_mismatch.append(pid)

    return {
        "missing_in_bank": missing_in_bank,
        "unmatched_in_bank": unmatched_in_bank,
        "amount_mismatch": amount_mismatch,
        "duplicate_in_bank": duplicate_in_bank,
    }
''',
                "javascript": '''function reconcileLedger(internalPayouts, bankStatements) {
  const internalMap = new Map();
  for (const p of internalPayouts) {
    internalMap.set(p.payout_id, p.amount_cents);
  }
  const bankGroups = new Map();
  for (const row of bankStatements) {
    if (!bankGroups.has(row.payout_id)) bankGroups.set(row.payout_id, []);
    bankGroups.get(row.payout_id).push(row.amount_cents);
  }

  const allIds = [...internalMap.keys()];
  for (const pid of bankGroups.keys()) {
    if (!internalMap.has(pid)) allIds.push(pid);
  }

  const missing_in_bank = [];
  const unmatched_in_bank = [];
  const amount_mismatch = [];
  const duplicate_in_bank = [];

  for (const pid of allIds) {
    const bList = bankGroups.get(pid) || [];
    if (bList.length === 0) {
      missing_in_bank.push(pid);
    } else if (!internalMap.has(pid)) {
      unmatched_in_bank.push(pid);
    } else if (bList.length >= 2) {
      duplicate_in_bank.push(pid);
    } else if (internalMap.get(pid) !== bList[0]) {
      amount_mismatch.push(pid);
    }
  }
  return { missing_in_bank, unmatched_in_bank, amount_mismatch, duplicate_in_bank };
}
''',
                "typescript": '''function reconcileLedger(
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

  const allIds: string[] = Array.from(internalMap.keys());
  for (const pid of Array.from(bankGroups.keys())) {
    if (!internalMap.has(pid)) allIds.push(pid);
  }

  const missing_in_bank: string[] = [];
  const unmatched_in_bank: string[] = [];
  const amount_mismatch: string[] = [];
  const duplicate_in_bank: string[] = [];

  for (const pid of allIds) {
    const bList = bankGroups.get(pid) || [];
    if (bList.length === 0) {
      missing_in_bank.push(pid);
    } else if (!internalMap.has(pid)) {
      unmatched_in_bank.push(pid);
    } else if (bList.length >= 2) {
      duplicate_in_bank.push(pid);
    } else if (internalMap.get(pid) !== bList[0]) {
      amount_mismatch.push(pid);
    }
  }
  return { missing_in_bank, unmatched_in_bank, amount_mismatch, duplicate_in_bank };
}
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing multi-currency settlement calculator is pre-loaded in the editor, "
                "but it has boundary errors in anomaly detection and computes processing fees at the wrong granularity. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份多币种清算批次计算的初版实现，但它在异常交易阈值边界、零金额校验与手续费计算粒度上存在缺陷。"
                "请先读码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Strict > instead of >= on anomaly threshold: transactions with usd_cents == anomaly_threshold_usd_cents are not flagged as anomalies and leak into merchant settlements / 异常阈值边界差一：使用严格 > 而非 >=，金额恰好等于异常阈值的交易未被拦截。",
                "Checks amt < 0 instead of amt <= 0: fails to flag zero-amount transactions as anomalies / 零金额校验遗漏：仅拦截 amt < 0 而未拦截 amt == 0 的异常交易。",
                "Computes fee_cents on aggregated merchant charge_usd_cents instead of per CHARGE transaction: causes integer floor rounding drift across multiple charges / 手续费计算粒度错误：对商户总收款额统一算手续费，而非逐笔 CHARGE 向下取整后累加。",
            ],
            "debug_starter_code": {
                "python": '''def compute_settlement_batches(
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
        if amt < 0 or rate <= 0:
            anomalies.add(tx_id)
            continue

        usd_cents = (amt * rate) // 10000
        if usd_cents > anomaly_threshold_usd_cents:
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
            bucket["charge_usd_cents"] += usd_cents
        elif tx["type"] == "REFUND":
            bucket["refund_usd_cents"] += usd_cents

    for bucket in settlements.values():
        bucket["fee_cents"] = (bucket["charge_usd_cents"] * fee_bps) // 10000
        bucket["net_payout_cents"] = (
            bucket["charge_usd_cents"] - bucket["refund_usd_cents"] - bucket["fee_cents"]
        )

    return {
        "settlements": settlements,
        "anomalies": sorted(anomalies),
    }
''',
                "javascript": '''function computeSettlementBatches(transactions, fxRatesBps, feeBps, anomalyThresholdUsdCents) {
  const settlements = {};
  const anomalies = new Set();

  for (const tx of transactions) {
    const txId = tx.tx_id;
    const amt = tx.amount_minor;
    const rate = Object.prototype.hasOwnProperty.call(fxRatesBps, tx.currency) ? fxRatesBps[tx.currency] : 0;
    if (amt < 0 || rate <= 0) {
      anomalies.add(txId);
      continue;
    }
    const usdCents = Math.floor((amt * rate) / 10000);
    if (usdCents > anomalyThresholdUsdCents) {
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
      bucket.charge_usd_cents += usdCents;
    } else if (tx.type === "REFUND") {
      bucket.refund_usd_cents += usdCents;
    }
  }

  for (const mid of Object.keys(settlements)) {
    const bucket = settlements[mid];
    bucket.fee_cents = Math.floor((bucket.charge_usd_cents * feeBps) / 10000);
    bucket.net_payout_cents = bucket.charge_usd_cents - bucket.refund_usd_cents - bucket.fee_cents;
  }

  return {
    settlements,
    anomalies: Array.from(anomalies).sort(),
  };
}
''',
                "typescript": '''function computeSettlementBatches(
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
    const rate: number = Object.prototype.hasOwnProperty.call(fxRatesBps, tx.currency)
      ? fxRatesBps[tx.currency]
      : 0;
    if (amt < 0 || rate <= 0) {
      anomalies.add(txId);
      continue;
    }
    const usdCents = Math.floor((amt * rate) / 10000);
    if (usdCents > anomalyThresholdUsdCents) {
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
      bucket.charge_usd_cents += usdCents;
    } else if (tx.type === "REFUND") {
      bucket.refund_usd_cents += usdCents;
    }
  }

  for (const mid of Object.keys(settlements)) {
    const bucket = settlements[mid];
    bucket.fee_cents = Math.floor((bucket.charge_usd_cents * feeBps) / 10000);
    bucket.net_payout_cents = bucket.charge_usd_cents - bucket.refund_usd_cents - bucket.fee_cents;
  }

  return {
    settlements,
    anomalies: Array.from(anomalies).sort(),
  };
}
''',
            },
        },
    },

    # =========================================================================
    # 9. backend-cache-ttl-mid
    # =========================================================================
    "backend-cache-ttl-mid": {
        1: {
            "debug_task_note_en": (
                "A colleague's TTL cache simulator is pre-loaded in the editor, "
                "but it has an off-by-one expiration check and mishandles non-positive TTL updates. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份 TTL 缓存模拟器的初版代码，但它在过期时间戳边界判断与非正 TTL 写入处理上存在缺陷。"
                "请先读码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Off-by-one expiry boundary: checks `ts <= expires_at` instead of strict `ts < expires_at`, treating a key at exact expiration timestamp `ts == expires_at` as still live / 过期边界差一：使用 `ts <= expires_at` 而非严格 `ts < expires_at`，导致恰好到期时刻仍返回旧值。",
                "Non-positive TTL ignored instead of deleting existing key: on `SET` with `ttl <= 0`, skips the operation without removing any previously stored live entry for that key / 非正 TTL 未删除已有键：执行 `ttl <= 0` 的 SET 时仅跳过而未清理该键原有的存活记录。",
            ],
            "debug_starter_code": {
                "python": '''def simulate_ttl_cache(ops: list[list]) -> list:
    store: dict[str, tuple[object, int]] = {}
    out: list = []
    for op in ops:
        kind = op[0]
        if kind == "SET":
            _, key, val, ttl, ts = op
            if ttl <= 0:
                continue
            store[key] = (val, ts + ttl)
        elif kind == "GET":
            _, key, ts = op
            entry = store.get(key)
            if entry is not None and ts <= entry[1]:
                out.append(entry[0])
            else:
                store.pop(key, None)
                out.append(None)
        elif kind == "DEL":
            _, key, _ = op
            store.pop(key, None)
    return out
''',
                "javascript": '''function simulateTtlCache(ops) {
  const store = new Map();
  const out = [];
  for (const op of ops) {
    const kind = op[0];
    if (kind === "SET") {
      const [, key, val, ttl, ts] = op;
      if (ttl <= 0) {
        continue;
      }
      store.set(key, [val, ts + ttl]);
    } else if (kind === "GET") {
      const [, key, ts] = op;
      const entry = store.get(key);
      if (entry !== undefined && ts <= entry[1]) {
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
''',
                "typescript": '''function simulateTtlCache(ops: any[][]): any[] {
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
        continue;
      }
      store.set(key, [val, ts + ttl]);
    } else if (kind === "GET") {
      const key: string = op[1];
      const ts: number = op[2];
      const entry = store.get(key);
      if (entry !== undefined && ts <= entry[1]) {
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
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing LRU + TTL cache implementation is pre-loaded in the editor, "
                "but it fails to refresh recency on cache hits/updates and forgets to purge expired entries before capacity eviction. "
                "Read the code, run Sample Tests, explain the defects aloud, and fix them."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份 LRU + TTL 缓存的初版实现，但它在命中读取和覆写时未刷新活跃度，且在触发容量淘汰前未先清理已过期键。"
                "请先阅读代码并运行样例测试分析失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "GET hit does not refresh LRU recency: reads the entry without moving the key to the MRU end, causing recently accessed keys to be evicted early / GET 命中未刷新 LRU 顺序：读取命中后未将该键移动到最近使用端，导致热键被错误淘汰。",
                "SET update does not refresh recency and skips expired-key purge before capacity check: updating an existing key leaves it in its old LRU position, and inserting a new key does not reclaim expired keys before evicting a live key / SET 未刷新顺序且淘汰前未清理过期键：更新已有键未移至 MRU 端，写入新键时也未先清除已过期条目就触发容量淘汰。",
            ],
            "debug_starter_code": {
                "python": '''from collections import OrderedDict


def simulate_lru_ttl_cache(capacity: int, ops: list[list]) -> list:
    cache: OrderedDict[str, tuple[object, int]] = OrderedDict()
    out: list = []

    for op in ops:
        kind = op[0]
        if kind == "SET":
            _, key, val, ttl, ts = op
            if ttl <= 0 or capacity <= 0:
                cache.pop(key, None)
                continue
            if key in cache:
                cache[key] = (val, ts + ttl)
            else:
                if len(cache) >= capacity:
                    cache.popitem(last=False)
                cache[key] = (val, ts + ttl)
        elif kind == "GET":
            _, key, ts = op
            entry = cache.get(key)
            if entry is not None and ts < entry[1]:
                out.append(entry[0])
            else:
                cache.pop(key, None)
                out.append(None)
        elif kind == "DEL":
            _, key, _ = op
            cache.pop(key, None)

    return out
''',
                "javascript": '''function simulateLruTtlCache(capacity, ops) {
  const cache = new Map();
  const out = [];

  for (const op of ops) {
    const kind = op[0];
    if (kind === "SET") {
      const [, key, val, ttl, ts] = op;
      if (ttl <= 0 || capacity <= 0) {
        cache.delete(key);
        continue;
      }
      if (cache.has(key)) {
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
''',
                "typescript": '''function simulateLruTtlCache(capacity: number, ops: any[][]): any[] {
  const cache = new Map<string, [any, number]>();
  const out: any[] = [];

  for (const op of ops) {
    const kind: string = op[0];
    if (kind === "SET") {
      const key: string = op[1];
      const val: any = op[2];
      const ttl: number = op[3];
      const ts: number = op[4];
      if (ttl <= 0 || capacity <= 0) {
        cache.delete(key);
        continue;
      }
      if (cache.has(key)) {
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
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's multi-tenant cache simulator is pre-loaded in the editor, "
                "but its metrics tracking has bugs around eviction counting, hit-rate rounding, and idle tenants. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份多租户缓存模拟器的初版代码，但它的指标统计在淘汰计数、命中率取整与无操作租户输出方面存在缺陷。"
                "请先读码并运行样例测试排查问题，口头解释后再修复。"
            ),
            "debug_bugs_rubric": [
                "Counts INVALIDATE_PREFIX deletions as evictions: increments stats[tid]['evictions'] during prefix invalidation instead of counting only capacity-driven LRU evictions / 前缀失效误计入淘汰数：INVALIDATE_PREFIX 删除键时错误递增了 evictions 计数。",
                "Uses round() instead of integer floor division for hit_rate_pct: rounds 200/3 to 67 instead of flooring to 66 / 命中率误用四舍五入：应使用整除向下取整 `(hits * 100) // total` 而非四舍五入。",
                "Omits untouched tenants from metrics: fails to pre-initialize stats for all tenants listed in tenant_limits when they receive zero operations / 遗漏无操作租户指标：未预先为 tenant_limits 中所有租户初始化零值统计项。",
            ],
            "debug_starter_code": {
                "python": '''from collections import OrderedDict


def simulate_multitenant_cache(tenant_limits: dict[str, int], ops: list[list]) -> dict:
    caches: dict[str, OrderedDict[str, tuple[object, int]]] = {}
    stats: dict[str, dict[str, int]] = {}

    def ensure_tenant(tid: str) -> None:
        if tid not in caches:
            caches[tid] = OrderedDict()
        if tid not in stats:
            stats[tid] = {"hits": 0, "misses": 0, "evictions": 0}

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
                stats[tid]["evictions"] += 1

    metrics: dict[str, dict[str, int]] = {}
    for tid, st in stats.items():
        total = st["hits"] + st["misses"]
        rate = round((st["hits"] * 100) / total) if total > 0 else 0
        metrics[tid] = {
            "hits": st["hits"],
            "misses": st["misses"],
            "hit_rate_pct": rate,
            "evictions": st["evictions"],
        }

    return {"results": results, "metrics": metrics}
''',
                "javascript": '''function simulateMultitenantCache(tenantLimits, ops) {
  const caches = new Map();
  const stats = new Map();

  function ensureTenant(tid) {
    if (!caches.has(tid)) caches.set(tid, new Map());
    if (!stats.has(tid)) stats.set(tid, { hits: 0, misses: 0, evictions: 0 });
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
        if (k.startsWith(prefix)) {
          c.delete(k);
          stats.get(tid).evictions += 1;
        }
      }
    }
  }

  const metrics = {};
  for (const [tid, st] of Array.from(stats.entries())) {
    const total = st.hits + st.misses;
    const rate = total > 0 ? Math.round((st.hits * 100) / total) : 0;
    metrics[tid] = {
      hits: st.hits,
      misses: st.misses,
      hit_rate_pct: rate,
      evictions: st.evictions,
    };
  }
  return { results, metrics };
}
''',
                "typescript": '''function simulateMultitenantCache(
  tenantLimits: Record<string, number>,
  ops: any[][]
): Record<string, any> {
  const caches = new Map<string, Map<string, [any, number]>>();
  const stats = new Map<string, { hits: number; misses: number; evictions: number }>();

  function ensureTenant(tid: string): void {
    if (!caches.has(tid)) caches.set(tid, new Map<string, [any, number]>());
    if (!stats.has(tid)) stats.set(tid, { hits: 0, misses: 0, evictions: 0 });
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
        if (k.startsWith(prefix)) {
          c.delete(k);
          stats.get(tid)!.evictions += 1;
        }
      }
    }
  }

  const metrics: Record<string, Record<string, number>> = {};
  for (const [tid, st] of Array.from(stats.entries())) {
    const total = st.hits + st.misses;
    const rate = total > 0 ? Math.round((st.hits * 100) / total) : 0;
    metrics[tid] = {
      hits: st.hits,
      misses: st.misses,
      hit_rate_pct: rate,
      evictions: st.evictions,
    };
  }
  return { results, metrics };
}
''',
            },
        },
    },

    # =========================================================================
    # 10. backend-job-queue-mid
    # =========================================================================
    "backend-job-queue-mid": {
        1: {
            "debug_task_note_en": (
                "An existing delayed-job scheduler is pre-loaded in the editor, "
                "but it has an inverted priority comparator and assumes input jobs arrive pre-sorted. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份延迟任务调度器的初版实现，但它的优先级比较方向相反且错误假设输入任务已按可用时间排好序。"
                "请先读码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Inverted priority ordering: treats larger priority numbers as higher urgency instead of smaller numbers (priority 1 must beat priority 5) / 优先级方向相反：误把较大的 priority 整数视为更高优先级（应为数值越小越紧急）。",
                "Missing initial sort by available_at: scans input jobs directly without sorting by (available_at, priority, job_id), failing when earlier jobs appear later in the input list / 遗漏输入任务排序：未先按 available_at 排序就直接推进游标，导致乱序输入时调度错误。",
            ],
            "debug_starter_code": {
                "python": '''import heapq


def schedule_delayed_jobs(jobs: list[dict]) -> list[str]:
    pending = list(jobs)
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
            heapq.heappush(ready, (-j["priority"], j["available_at"], j["job_id"], j["duration"]))
            idx += 1
        _, _, jid, dur = heapq.heappop(ready)
        order.append(jid)
        now += dur

    return order
''',
                "javascript": '''function scheduleDelayedJobs(jobs) {
  const pending = jobs.slice();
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
        cur.priority > best.priority ||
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
''',
                "typescript": '''function scheduleDelayedJobs(jobs: Array<Record<string, any>>): string[] {
  const pending = jobs.slice();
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
        cur.priority > best.priority ||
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
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "A colleague's retry-and-DLQ job simulator is pre-loaded in the editor, "
                "but it cuts off retries one attempt too early and forgets to cap exponential backoff. "
                "Read the code, run Sample Tests, explain the root causes aloud, and fix them."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份任务重试与死信队列（DLQ）模拟器的初版代码，但它少算了 1 次重试机会且遗漏了指数退避上限截断。"
                "请先读码并运行样例测试定位失败原因，口头解释后再修复。"
            ),
            "debug_bugs_rubric": [
                "Off-by-one retry budget: checks `attempt + 1 < max_retries` instead of `attempt < max_retries`, treating max_retries as total attempts rather than retries after the initial attempt / 重试次数差一：使用 `attempt + 1 < max_retries` 而非 `attempt < max_retries`，将 max_retries 误当作总执行次数，导致任务提前进入 DLQ。",
                "Missing max_backoff cap: computes `base_backoff * (2 ** attempt)` without clamping to `max_backoff` / 遗漏退避上限：计算指数退避延迟时未使用 `min(max_backoff, ...)` 截断。",
            ],
            "debug_starter_code": {
                "python": '''import heapq


def simulate_retry_dlq(jobs: list[dict], base_backoff: int, max_backoff: int) -> dict:
    future: list[tuple[int, int, str, int, dict]] = []
    for j in jobs:
        heapq.heappush(future, (j["available_at"], j["priority"], j["job_id"], 0, j))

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
        elif att + 1 < j["max_retries"]:
            delay = base_backoff * (1 << att)
            heapq.heappush(future, (finish + delay, prio, jid, att + 1, j))
        else:
            dlq.append(jid)

    dlq.sort()
    return {"completed": completed, "dlq": dlq, "attempts": attempts}
''',
                "javascript": '''function simulateRetryDlq(jobs, baseBackoff, maxBackoff) {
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
    } else if (item.attempt + 1 < item.max_retries) {
      const delay = baseBackoff * Math.pow(2, item.attempt);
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
''',
                "typescript": '''function simulateRetryDlq(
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
    } else if (item.attempt + 1 < item.max_retries) {
      const delay = baseBackoff * Math.pow(2, item.attempt);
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
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing multi-tenant fair worker-pool scheduler is pre-loaded in the editor, "
                "but it orders job priority ahead of tenant fairness and omits the final job-ID tie-breaker. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份多租户公平调度工作池的初版实现，但它把任务优先级排在了租户在途负载公平性之前，且缺少 job_id 平局兜底。"
                "请先阅读代码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Priority ranked ahead of tenant fairness: compares (priority, cur_load, available_at) instead of (cur_load, priority, available_at, job_id), letting a busy tenant starve an idle tenant with a slightly lower-priority job / 公平性排序键顺序错误：先比较 priority 再比较租户当前在途数 cur_load，导致已有任务在跑的租户抢占空闲租户的工作槽。",
                "Missing job_id tie-breaker: omits job_id ascending comparison when cur_load, priority, and available_at are all equal / 缺少 job_id 兜底比较：当负载、优先级与可用时间都相同时未按 job_id 字典序稳定选择。",
            ],
            "debug_starter_code": {
                "python": '''def schedule_fair_worker_pool(
    jobs: list[dict], num_workers: int, tenant_concurrency_cap: int
) -> dict:
    if not jobs:
        return {"timeline": [], "makespan": 0}

    unstarted = list(jobs)
    running: list[tuple[int, str]] = []
    in_flight: dict[str, int] = {}
    timeline: list[list] = []
    makespan = 0
    t = 0

    while unstarted:
        still_running: list[tuple[int, str]] = []
        for end_t, tid in running:
            if end_t <= t:
                in_flight[tid] -= 1
            else:
                still_running.append((end_t, tid))
        running = still_running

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
                key = (j["priority"], cur_load, j["available_at"])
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

        candidates: list[int] = []
        if running:
            candidates.append(min(end_t for end_t, _ in running))
        if len(running) < num_workers:
            for j in unstarted:
                if j["available_at"] > t and in_flight.get(j["tenant_id"], 0) < tenant_concurrency_cap:
                    candidates.append(j["available_at"])
        t = min(candidates)

    return {"timeline": timeline, "makespan": makespan}
''',
                "javascript": '''function scheduleFairWorkerPool(jobs, numWorkers, tenantConcurrencyCap) {
  if (!jobs.length) return { timeline: [], makespan: 0 };

  const unstarted = jobs.slice();
  let running = [];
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
            j.priority < b.priority ||
            (j.priority === b.priority && load < bestLoad) ||
            (j.priority === b.priority && load === bestLoad && j.available_at < b.available_at)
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
''',
                "typescript": '''function scheduleFairWorkerPool(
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
            j.priority < b.priority ||
            (j.priority === b.priority && load < bestLoad) ||
            (j.priority === b.priority && load === bestLoad && j.available_at < b.available_at)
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
''',
            },
        },
    },

    # =========================================================================
    # 11. backend-feature-flag-mid
    # =========================================================================
    "backend-feature-flag-mid": {
        1: {
            "debug_task_note_en": (
                "A colleague's feature-flag rule evaluator is pre-loaded in the editor, "
                "but it has subtle precedence bugs with kill-switches, missing attributes under 'neq', and rule short-circuiting. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份特性开关规则求值的初版代码，但它在全局关闭开关优先级、缺失属性执行 neq 判断以及首条命中规则短路方面存在缺陷。"
                "请先阅读代码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Allowlist evaluated before kill-switch (`enabled == False`): allowlisted users still receive their override variation even when the flag is disabled / 白名单优先级误高于总开关：当 enabled 为 false 时未先返回 off_variation，导致白名单用户绕过关闭开关。",
                "Missing/null attribute evaluates to True for `neq`: fails to return False upfront when `attr` is absent or null, so `None != 'free'` matches erroneously / 缺失或 null 属性对 neq 误判为真：未在开头统一过滤缺失/null 属性，导致缺失字段误匹配 neq 规则。",
                "Missing break on first matching rule: continues evaluating later rules so subsequent matches overwrite the first matching variation / 匹配首条规则后未提前 break：后续规则继续匹配并覆盖了先命中的变体。",
            ],
            "debug_starter_code": {
                "python": '''def evaluate_flag_rules(flag_config: dict, users: list[dict]) -> dict[str, str]:
    enabled = bool(flag_config.get("enabled", False))
    off_var = flag_config["off_variation"]
    allowlist = flag_config.get("allowlist") or {}
    rules = flag_config.get("rules") or []
    default_var = flag_config["default_variation"]

    def match_cond(attrs: dict, cond: dict) -> bool:
        attr = cond["attr"]
        op = cond["op"]
        target = cond["value"]
        uval = attrs.get(attr)
        if op == "neq":
            return uval != target
        if uval is None:
            return False
        if op == "eq":
            return uval == target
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
        if uid in allowlist:
            result[uid] = allowlist[uid]
            continue
        if not enabled:
            result[uid] = off_var
            continue
        attrs = u.get("attributes") or {}
        assigned = default_var
        for rule in rules:
            conds = rule.get("conditions") or []
            if all(match_cond(attrs, c) for c in conds):
                assigned = rule["variation"]
        result[uid] = assigned
    return result
''',
                "javascript": '''function evaluateFlagRules(flagConfig, users) {
  const enabled = Boolean(flagConfig.enabled);
  const offVar = flagConfig.off_variation;
  const allowlist = flagConfig.allowlist || {};
  const rules = flagConfig.rules || [];
  const defaultVar = flagConfig.default_variation;

  function matchCond(attrs, cond) {
    const attr = cond.attr;
    const op = cond.op;
    const target = cond.value;
    const uval = Object.prototype.hasOwnProperty.call(attrs, attr) ? attrs[attr] : null;
    if (op === "neq") return uval !== target;
    if (uval === null || uval === undefined) return false;
    if (op === "eq") return uval === target;
    if (op === "in") return Array.isArray(target) && target.includes(uval);
    if (op === "gte") return typeof uval === "number" && uval >= target;
    if (op === "lte") return typeof uval === "number" && uval <= target;
    return false;
  }

  const result = {};
  for (const u of users) {
    const uid = u.user_id;
    if (Object.prototype.hasOwnProperty.call(allowlist, uid)) {
      result[uid] = allowlist[uid];
      continue;
    }
    if (!enabled) {
      result[uid] = offVar;
      continue;
    }
    const attrs = u.attributes || {};
    let assigned = defaultVar;
    for (const rule of rules) {
      const conds = rule.conditions || [];
      if (conds.every((c) => matchCond(attrs, c))) {
        assigned = rule.variation;
      }
    }
    result[uid] = assigned;
  }
  return result;
}
''',
                "typescript": '''function evaluateFlagRules(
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
    const op: string = cond.op;
    const target = cond.value;
    const uval = Object.prototype.hasOwnProperty.call(attrs, attr) ? attrs[attr] : null;
    if (op === "neq") return uval !== target;
    if (uval === null || uval === undefined) return false;
    if (op === "eq") return uval === target;
    if (op === "in") return Array.isArray(target) && target.includes(uval);
    if (op === "gte") return typeof uval === "number" && uval >= target;
    if (op === "lte") return typeof uval === "number" && uval <= target;
    return false;
  }

  const result: Record<string, string> = {};
  for (const u of users) {
    const uid: string = u.user_id;
    if (Object.prototype.hasOwnProperty.call(allowlist, uid)) {
      result[uid] = allowlist[uid];
      continue;
    }
    if (!enabled) {
      result[uid] = offVar;
      continue;
    }
    const attrs: Record<string, any> = u.attributes || {};
    let assigned = defaultVar;
    for (const rule of rules) {
      const conds: Array<Record<string, any>> = rule.conditions || [];
      if (conds.every((c) => matchCond(attrs, c))) {
        assigned = rule.variation;
      }
    }
    result[uid] = assigned;
  }
  return result;
}
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing percentage-rollout bucketer is pre-loaded in the editor, "
                "but it has an off-by-one interval boundary check and undercounts sticky-override users in bucket_counts. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份灰度流量分桶的初版实现，但它在权重区间边界判断与粘性覆盖用户计数方面存在缺陷。"
                "请先读码并运行样例测试分析失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Off-by-one bucket interval boundary: checks `b <= cum + weight` instead of half-open `b < cum + weight`, assigning boundary users to the previous or zero-weight variation / 分桶区间边界差一：使用 `<=` 而非半开区间 `<`，导致恰好落在分界点或零权重桶上的用户被错误归桶。",
                "Omits sticky_overrides from bucket_counts: increments bucket_counts only for hashed users instead of all assigned users / bucket_counts 漏计粘性覆盖用户：仅在走哈希分支时累加 bucket_counts，遗漏了 sticky_overrides 中的用户。",
            ],
            "debug_starter_code": {
                "python": '''def assign_rollout_buckets(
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
            assignments[uid] = sticky_overrides[uid]
            continue
        b = compute_bucket(uid)
        chosen = "control"
        cum = 0
        for var_name, weight in rollout_weights:
            if b <= cum + weight:
                chosen = var_name
                break
            cum += weight
        assignments[uid] = chosen
        bucket_counts[chosen] = bucket_counts.get(chosen, 0) + 1

    return {"assignments": assignments, "bucket_counts": bucket_counts}
''',
                "javascript": '''function assignRolloutBuckets(flagKey, salt, rolloutWeights, stickyOverrides, userIds) {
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
    if (Object.prototype.hasOwnProperty.call(stickyOverrides, uid)) {
      assignments[uid] = stickyOverrides[uid];
      continue;
    }
    const b = computeBucket(uid);
    let chosen = "control";
    let cum = 0;
    for (const [varName, weight] of rolloutWeights) {
      if (b <= cum + weight) {
        chosen = varName;
        break;
      }
      cum += weight;
    }
    assignments[uid] = chosen;
    bucket_counts[chosen] = (bucket_counts[chosen] || 0) + 1;
  }

  return { assignments, bucket_counts };
}
''',
                "typescript": '''function assignRolloutBuckets(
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
    if (Object.prototype.hasOwnProperty.call(stickyOverrides, uid)) {
      assignments[uid] = stickyOverrides[uid];
      continue;
    }
    const b = computeBucket(uid);
    let chosen = "control";
    let cum = 0;
    for (const [varName, weight] of rolloutWeights) {
      if (b <= cum + weight) {
        chosen = varName;
        break;
      }
      cum += weight;
    }
    assignments[uid] = chosen;
    bucket_counts[chosen] = (bucket_counts[chosen] || 0) + 1;
  }

  return { assignments, bucket_counts };
}
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's flag-DAG and mutex-group evaluator is pre-loaded in the editor, "
                "but its mutex slot selection overwrites earlier winners and its rollout fallback hardcodes 'control'. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份带前置依赖 DAG 与互斥实验组的开关求值初版代码，但它的互斥槽位选择会覆盖首个命中的获胜实验，且分桶未命中时硬编码了 'control'。"
                "请先阅读代码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Mutex slot winner overwritten by later slots: omits `winner is None` guard (or `break`) when scanning mutex slots, so any earlier bucket match gets overwritten by the last slot / 互斥实验获胜者被后续槽位覆盖：遍历互斥槽位时缺少 `winner is None` 判断（或未及时 break），导致命中前槽位后仍被后槽位覆盖。",
                "Hardcoded 'control' rollout fallback: falls back to literal 'control' instead of the flag's own `off_variation` when the rollout bucket exceeds the sum of weights / 分桶兜底值硬编码：当桶值大于等于权重总和时返回硬编码 'control' 而非该开关配置的 `off_variation`。",
            ],
            "debug_starter_code": {
                "python": '''def evaluate_flag_dag(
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
            if gb < cum + weight:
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
        chosen = "control"
        cum = 0
        for var_name, weight in cfg.get("rollout_weights", []):
            if fb < cum + weight:
                chosen = var_name
                break
            cum += weight
        memo[fkey] = chosen
        return chosen

    return {fkey: eval_flag(fkey) for fkey in flags}
''',
                "javascript": '''function evaluateFlagDag(flags, mutexGroups, userId) {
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
      if (gb < cum + weight) {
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
    let chosen = "control";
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
''',
                "typescript": '''function evaluateFlagDag(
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
      if (gb < cum + weight) {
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
    let chosen = "control";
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
''',
            },
        },
    },

    # =========================================================================
    # 12. backend-inventory-lock-senior
    # =========================================================================
    "backend-inventory-lock-senior": {
        1: {
            "debug_task_note_en": (
                "An existing multi-SKU inventory reservation processor is pre-loaded in the editor, "
                "but it performs non-atomic stock deductions and allows cancelling already confirmed orders. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份多 SKU 库存预占处理器的初版代码，但它在预占扣减时缺少原子性校验且允许取消已确认订单。"
                "请先读码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Non-atomic partial stock deduction on RESERVE: decrements stock SKU-by-SKU inside the validation loop without rolling back earlier SKUs when a later SKU fails, leaking stock on rejected reservations / 预占非原子扣减：在校验循环中边检查边扣减库存，当后续 SKU 库存不足导致预占被拒时未回滚前面已扣减的 SKU。",
                "Allows cancelling CONFIRMED reservations: checks `rec['status'] != 'CANCELLED'` instead of `rec['status'] == 'HELD'` on CANCEL, letting confirmed orders be cancelled and falsely restoring stock / 允许取消已确认订单：CANCEL 分支未限制仅 `HELD` 状态可取消，导致已 `CONFIRMED` 的订单被错误取消并回补库存。",
            ],
            "debug_starter_code": {
                "python": '''def process_reservations(initial_stock: dict[str, int], ops: list[dict]) -> dict:
    stock = dict(initial_stock)
    reservations: dict[str, dict] = {}
    events: list[dict] = []

    for op in ops:
        kind = op["op"]
        rid = op["res_id"]
        if kind == "RESERVE":
            items = op.get("items") or {}
            if rid in reservations or len(items) == 0:
                events.append({"res_id": rid, "status": "REJECTED"})
                continue
            ok = True
            for sku, qty in items.items():
                if qty <= 0 or stock.get(sku, 0) < qty:
                    ok = False
                    break
                stock[sku] -= qty
            if ok:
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
            if rec and rec["status"] != "CANCELLED":
                rec["status"] = "CANCELLED"
                for sku, qty in rec["items"].items():
                    stock[sku] += qty
                events.append({"res_id": rid, "status": "CANCELLED"})
            else:
                events.append({"res_id": rid, "status": "FAILED"})

    return {"events": events, "remaining_stock": stock}
''',
                "javascript": '''function processReservations(initialStock, ops) {
  const stock = { ...initialStock };
  const reservations = new Map();
  const events = [];

  for (const op of ops) {
    const kind = op.op;
    const rid = op.res_id;
    if (kind === "RESERVE") {
      const items = op.items || {};
      const entries = Object.entries(items);
      if (reservations.has(rid) || entries.length === 0) {
        events.push({ res_id: rid, status: "REJECTED" });
        continue;
      }
      let ok = true;
      for (const [sku, qty] of entries) {
        const avail = Object.prototype.hasOwnProperty.call(stock, sku) ? stock[sku] : 0;
        if (qty <= 0 || avail < qty) {
          ok = false;
          break;
        }
        stock[sku] -= qty;
      }
      if (ok) {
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
      if (rec && rec.status !== "CANCELLED") {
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
''',
                "typescript": '''function processReservations(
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
      if (reservations.has(rid) || entries.length === 0) {
        events.push({ res_id: rid, status: "REJECTED" });
        continue;
      }
      let ok = true;
      for (const [sku, qty] of entries) {
        const avail = Object.prototype.hasOwnProperty.call(stock, sku) ? stock[sku] : 0;
        if (qty <= 0 || avail < qty) {
          ok = false;
          break;
        }
        stock[sku] -= qty;
      }
      if (ok) {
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
      if (rec && rec.status !== "CANCELLED") {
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
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "A colleague's TTL-based inventory reservation manager is pre-loaded in the editor, "
                "but it has an off-by-one expiration sweep boundary and computes EXTEND deadlines from the wrong base timestamp. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份带过期 TTL 的库存预占管理初版实现，但它在过期清理边界与 EXTEND 续期基准时间计算上存在缺陷。"
                "请先阅读代码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Off-by-one expiry sweep: uses strict `expires_at < now` instead of `expires_at <= now`, failing to reclaim holds expiring at the exact timestamp of an incoming operation / 过期清理边界差一：使用严格 `<` 而非 `<=`，在恰好到期时刻未先释放过期预占。",
                "EXTEND resets deadline from `ts + extra_ttl` instead of adding to `expires_at`: shortens or miscalculates the extended expiry instead of executing `rec['expires_at'] += extra_ttl` / 续期基准错误：EXTEND 将过期时间重置为 `ts + extra_ttl`，而非在原有 `expires_at` 基础上累加 `extra_ttl`。",
            ],
            "debug_starter_code": {
                "python": '''def process_ttl_reservations(
    initial_stock: dict[str, int], default_ttl: int, ops: list[dict]
) -> dict:
    stock = dict(initial_stock)
    reservations: dict[str, dict] = {}
    events: list[dict] = []
    expired_ids: list[str] = []

    def sweep(now: int) -> None:
        for rid, rec in reservations.items():
            if rec["status"] == "HELD" and rec["expires_at"] < now:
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
                rec["expires_at"] = ts + extra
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
''',
                "javascript": '''function processTtlReservations(initialStock, defaultTtl, ops) {
  const stock = { ...initialStock };
  const reservations = new Map();
  const events = [];
  const expiredIds = [];

  function sweep(now) {
    for (const [rid, rec] of Array.from(reservations.entries())) {
      if (rec.status === "HELD" && rec.expires_at < now) {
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
        rec.expires_at = ts + extra;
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
''',
                "typescript": '''function processTtlReservations(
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
      if (rec.status === "HELD" && rec.expires_at < now) {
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
        rec.expires_at = ts + extra;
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
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing flash-sale waitlist coordinator is pre-loaded in the editor, "
                "but its waitlist promotion skips per-user cap re-validation and suffers from head-of-line blocking on oversized requests. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份秒杀候补队列协调器的初版实现，但它在候补转正时遗漏了单用户限购二次校验，且遇到超大数量候补项时发生了队头阻塞。"
                "请先读码并运行样例测试分析失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Missing per-user cap re-check at waitlist promotion time: promotes a user's second waitlisted entry past their user_caps limit instead of marking it DROPPED_CAP / 候补转正时漏做限购二次校验：同一用户多个候补项连续转正时超出了 user_caps，未将其置为 DROPPED_CAP。",
                "Head-of-line blocking on oversized waitlist entry: breaks out of the promotion loop as soon as stock[sku] < entry.qty instead of keeping the oversized entry queued and continuing to check smaller entries behind it / 超大候补项导致队头阻塞：当队头所需数量超过剩余库存时直接 break 停止扫描，未能跳过它去满足排在后面的小额候补请求。",
            ],
            "debug_starter_code": {
                "python": '''def run_flash_sale_coordinator(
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
        for idx, entry in enumerate(q):
            qty = entry["qty"]
            uid = entry["user_id"]
            rid = entry["res_id"]
            if stock[sku] < qty:
                remaining_q.extend(q[idx:])
                break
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
''',
                "javascript": '''function runFlashSaleCoordinator(initialStock, userCaps, defaultTtl, ops) {
  const stock = { ...initialStock };
  const usedQuota = new Map();
  const reservations = new Map();
  const waitlists = new Map();
  for (const sku of Object.keys(stock)) waitlists.set(sku, []);
  const finalStates = {};
  const seenResIds = new Set();
  const opStatuses = [];
  const autoFulfilled = [];

  const qKey = (uid, sku) => `${uid}::${sku}`;
  const getQuota = (uid, sku) => usedQuota.get(qKey(uid, sku)) || 0;
  const addQuota = (uid, sku, delta) => usedQuota.set(qKey(uid, sku), getQuota(uid, sku) + delta);
  const exceedsCap = (uid, sku, qty) =>
    Object.prototype.hasOwnProperty.call(userCaps, sku) && getQuota(uid, sku) + qty > userCaps[sku];

  function promoteWaitlist(sku, now) {
    const q = waitlists.get(sku);
    if (!q || q.length === 0) return;
    const remaining = [];
    for (let i = 0; i < q.length; i++) {
      const entry = q[i];
      if (stock[sku] < entry.qty) {
        remaining.push(...q.slice(i));
        break;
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
''',
                "typescript": '''function runFlashSaleCoordinator(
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

  const qKey = (uid: string, sku: string): string => `${uid}::${sku}`;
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
    for (let i = 0; i < q.length; i++) {
      const entry = q[i];
      if (stock[sku] < entry.qty) {
        remaining.push(...q.slice(i));
        break;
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
''',
            },
        },
    },

    # =========================================================================
    # 13. backend-distributed-trace-senior
    # =========================================================================
    "backend-distributed-trace-senior": {
        1: {
            "debug_task_note_en": (
                "A colleague's distributed-trace span analyzer is pre-loaded in the editor, "
                "but it miscomputes self_time_ms when child spans overlap in parallel or exceed parent bounds due to clock skew. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份分布式链路 Span 分析的初版代码，但它在子 Span 并发重叠以及时钟偏移越界时计算 self_time_ms 有误。"
                "请先阅读代码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Sums raw child durations instead of merging overlapping child intervals: double-counts concurrent child spans, understating parent self_time_ms / 直接累加子 Span 耗时而非合并重叠区间：并发子调用被重复扣除，导致父节点 self_time_ms 偏小。",
                "Does not clamp child intervals to [parent.start_ms, parent.end_ms]: clock skew where a child extends outside its parent's window produces negative self_time_ms / 未将子区间裁剪至父区间边界：存在时钟偏移时子 Span 超出父 Span 范围，导致 self_time_ms 出现负值。",
            ],
            "debug_starter_code": {
                "python": '''def analyze_trace_spans(spans: list[dict]) -> dict:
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
        busy = sum(c["end_ms"] - c["start_ms"] for c in children[sid])
        self_time_ms[sid] = (pe - ps) - busy

    roots.sort()
    orphans.sort()
    return {"roots": roots, "orphans": orphans, "self_time_ms": self_time_ms}
''',
                "javascript": '''function analyzeTraceSpans(spans) {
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
    let busy = 0;
    for (const c of children.get(s.span_id)) {
      busy += c.end_ms - c.start_ms;
    }
    self_time_ms[s.span_id] = (pe - ps) - busy;
  }

  roots.sort();
  orphans.sort();
  return { roots, orphans, self_time_ms };
}
''',
                "typescript": '''function analyzeTraceSpans(spans: Array<Record<string, any>>): Record<string, any> {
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
    let busy = 0;
    for (const c of children.get(s.span_id)!) {
      busy += c.end_ms - c.start_ms;
    }
    self_time_ms[s.span_id] = (pe - ps) - busy;
  }

  roots.sort();
  orphans.sort();
  return { roots, orphans, self_time_ms };
}
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing critical-path tracer is pre-loaded in the editor, "
                "but its backward sweep cursor fails to filter overlapping parallel children and it emits children in reverse order. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份链路关键路径提取的初版实现，但它的逆向游标更新有误导致误纳入并行嵌套子 Span，且递归前未将选中的子 Span 反转回时间正序。"
                "请先读码并运行样例测试分析失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Updates backward sweep cursor to `best.end_ms` instead of `best.start_ms`: fails to skip overlapping parallel children that finished earlier inside `best`'s window (e.g. [50, 70] inside [40, 90]) / 逆向游标更新错误：将 `cursor` 更新为 `best.end_ms` 而非 `best.start_ms`，未能过滤落在当前关键子 Span 区间内的并发子调用。",
                "Forgets to reverse `selected` before DFS recursion: emits critical children in reverse-chronological order instead of pre-order chronological order / 遗漏反转回时间正序：未在递归前对逆向收集的 `selected` 调用 `reverse()`，导致 critical_spans 顺序颠倒。",
            ],
            "debug_starter_code": {
                "python": '''def compute_critical_path(spans: list[dict]) -> dict:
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
            cursor = best["end_ms"]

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
''',
                "javascript": '''function computeCriticalPath(spans) {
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
      cursor = best.end_ms;
    }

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
''',
                "typescript": '''function computeCriticalPath(spans: Array<Record<string, any>>): Record<string, any> {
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
      cursor = best.end_ms;
    }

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
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's multi-trace bottleneck profiler is pre-loaded in the editor, "
                "but it has subtle bugs in P95 percentile indexing, slow-trace threshold comparison, and multi-span service aggregation. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份多链路服务瓶颈分析器的初版代码，但它在 P95 百分位下标计算、慢链路阈值边界以及同服务多 Span 耗时汇总上存在隐蔽缺陷。"
                "请先读码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Off-by-one P95 index formula: uses `int(0.95 * n)` / `Math.floor(0.95 * n)` instead of `((95 * n + 99) // 100) - 1`, picking index 19 (max) instead of index 18 when n == 20 / P95 下标计算差一：使用 `floor(0.95 * n)` 而非 `((95 * n + 99) // 100) - 1`，在 20 个样本时误取到最大值而非第 19 项。",
                "Strict `>` on slow_threshold_ms: uses `dur > slow_threshold_ms` instead of `>=`, excluding slow traces whose duration equals the threshold / 慢链路阈值边界差一：使用严格 `>` 而非 `>=`，遗漏了耗时恰好等于慢阈值的链路。",
                "Takes max single-span self_time per service instead of summing within a trace: misidentifies bottleneck_service when a service's total self_time comes from multiple spans in the same trace / 同服务多 Span 未求和：瓶颈服务统计使用了单 Span 最大值而非该服务在单条链路内的 self_time_ms 总和。",
            ],
            "debug_starter_code": {
                "python": '''def profile_service_bottlenecks(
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
            if st > trace_svc_self.get(svc, -1):
                trace_svc_self[svc] = st

        if root is not None:
            dur = root["end_ms"] - root["start_ms"]
            if dur > slow_threshold_ms:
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
        p95_idx = int(0.95 * n)
        service_stats[svc] = {
            "span_count": n,
            "p95_self_ms": vals[p95_idx],
            "max_self_ms": vals[-1],
        }

    slow_traces.sort(key=lambda item: (-item["duration_ms"], item["trace_id"]))
    return {"service_stats": service_stats, "slow_traces": slow_traces}
''',
                "javascript": '''function profileServiceBottlenecks(traces, slowThresholdMs) {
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
      const prevMax = traceSvcSelf.has(svc) ? traceSvcSelf.get(svc) : -1;
      if (st > prevMax) traceSvcSelf.set(svc, st);
    }

    if (root) {
      const dur = root.end_ms - root.start_ms;
      if (dur > slowThresholdMs) {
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
    const p95Idx = Math.floor(0.95 * n);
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
''',
                "typescript": '''function profileServiceBottlenecks(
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
      const prevMax = traceSvcSelf.has(svc) ? traceSvcSelf.get(svc)! : -1;
      if (st > prevMax) traceSvcSelf.set(svc, st);
    }

    if (root) {
      const dur: number = root.end_ms - root.start_ms;
      if (dur > slowThresholdMs) {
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
    const p95Idx = Math.floor(0.95 * n);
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
''',
            },
        },
    },

    # =========================================================================
    # 14. backend-log-compaction-senior
    # =========================================================================
    "backend-log-compaction-senior": {
        1: {
            "debug_task_note_en": (
                "An existing WAL crash-recovery replayer is pre-loaded in the editor, "
                "but it flushes uncommitted transactions at EOF and scrambles intra-transaction PUT/DELETE ordering on commit. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份 WAL 崩溃恢复重放器的初版代码，但它在日志末尾误提交了未提交事务，且提交时打乱了同一事务内 PUT/DELETE 的先后顺序。"
                "请先阅读代码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Flushes uncommitted transactions at EOF: applies remaining open buffers in `active_tx` after the loop instead of discarding uncommitted transactions during crash recovery / 崩溃恢复误提交未完成事务：遍历完日志后将仍在 active_tx 中的未提交事务刷入 kv，破坏了原子性语义。",
                "Reorders PUT and DELETE within a committed transaction: applies all DELETEs before all PUTs on TX_COMMIT instead of replaying buffered operations in exact log order (breaking PUT-then-DELETE on the same key) / 事务内读写顺序错乱：提交时先执行全部 DELETE 再执行全部 PUT，导致同一事务内先 PUT 后 DELETE 的键未被正确删除。",
            ],
            "debug_starter_code": {
                "python": '''def replay_wal(records: list[dict]) -> dict[str, str]:
    kv: dict[str, str] = {}
    active_tx: dict[str, list[dict]] = {}

    def apply_tx(ops: list[dict]) -> None:
        for w in ops:
            if w["op"] == "DELETE":
                kv.pop(w["key"], None)
        for w in ops:
            if w["op"] == "PUT":
                kv[w["key"]] = w["value"]

    for rec in records:
        op = rec["op"]
        tx_id = rec.get("tx_id")

        if op == "TX_BEGIN":
            if tx_id:
                active_tx[tx_id] = []
        elif op == "TX_COMMIT":
            if tx_id and tx_id in active_tx:
                apply_tx(active_tx.pop(tx_id))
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

    for ops in active_tx.values():
        apply_tx(ops)

    return kv
''',
                "javascript": '''function replayWal(records) {
  const kv = {};
  const activeTx = new Map();

  function applyTx(ops) {
    for (const w of ops) {
      if (w.op === "DELETE") delete kv[w.key];
    }
    for (const w of ops) {
      if (w.op === "PUT") kv[w.key] = w.value;
    }
  }

  for (const rec of records) {
    const op = rec.op;
    const txId = rec.tx_id || null;

    if (op === "TX_BEGIN") {
      if (txId) activeTx.set(txId, []);
    } else if (op === "TX_COMMIT") {
      if (txId && activeTx.has(txId)) {
        const ops = activeTx.get(txId);
        activeTx.delete(txId);
        applyTx(ops);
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

  for (const ops of activeTx.values()) {
    applyTx(ops);
  }
  return kv;
}
''',
                "typescript": '''function replayWal(records: Array<Record<string, any>>): Record<string, string> {
  const kv: Record<string, string> = {};
  const activeTx = new Map<string, Array<Record<string, any>>>();

  function applyTx(ops: Array<Record<string, any>>): void {
    for (const w of ops) {
      if (w.op === "DELETE") delete kv[w.key];
    }
    for (const w of ops) {
      if (w.op === "PUT") kv[w.key] = w.value;
    }
  }

  for (const rec of records) {
    const op: string = rec.op;
    const txId: string | null = rec.tx_id || null;

    if (op === "TX_BEGIN") {
      if (txId) activeTx.set(txId, []);
    } else if (op === "TX_COMMIT") {
      if (txId && activeTx.has(txId)) {
        const ops = activeTx.get(txId)!;
        activeTx.delete(txId);
        applyTx(ops);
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

  for (const ops of Array.from(activeTx.values())) {
    applyTx(ops);
  }
  return kv;
}
''',
            },
        },
        2: {
            "debug_task_note_en": (
                "A colleague's LSM-tree segment compactor is pre-loaded in the editor, "
                "but it always garbage-collects DELETE tombstones and relies on segment order instead of LSN comparison. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份 LSM 树分段压缩（Compaction）的初版代码，但它无条件丢弃了所有删除墓碑，且按段遍历顺序覆盖而非比较 LSN 大小。"
                "请先读码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Unconditionally drops DELETE tombstones: ignores `is_bottom_level`, deleting tombstones even on non-bottom levels where they are needed to shadow older keys below / 无条件丢弃删除墓碑：忽略了 `is_bottom_level` 参数，在非底层压缩时错误清除了墓碑并导致 tombstones_kept 为 0。",
                "Overwrites by segment iteration order instead of largest LSN: omits `rec['lsn'] > latest_by_key[k]['lsn']` comparison, letting stale older-LSN records in later segments clobber newer writes / 未按最大 LSN 胜出：直接按数组遍历顺序覆盖 `latest_by_key[k]`，段间 LSN 乱序时旧记录会覆盖新记录。",
            ],
            "debug_starter_code": {
                "python": '''def compact_segments(segments: list[list[dict]], is_bottom_level: bool) -> dict:
    total_records = 0
    latest_by_key: dict[str, dict] = {}

    for seg in segments:
        for rec in seg:
            total_records += 1
            k = rec["key"]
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
            continue
        compacted.append(rec)

    return {
        "compacted": compacted,
        "dropped_records": total_records - len(compacted),
        "tombstones_kept": tombstones_kept,
    }
''',
                "javascript": '''function compactSegments(segments, isBottomLevel) {
  let totalRecords = 0;
  const latestByKey = new Map();

  for (const seg of segments) {
    for (const rec of seg) {
      totalRecords += 1;
      const k = rec.key;
      latestByKey.set(k, {
        lsn: rec.lsn,
        op: rec.op,
        key: k,
        value: rec.op === "DELETE" ? null : rec.value,
      });
    }
  }

  const keys = Array.from(latestByKey.keys()).sort();
  const compacted = [];
  let tombstones_kept = 0;
  for (const k of keys) {
    const rec = latestByKey.get(k);
    if (rec.op === "DELETE") {
      continue;
    }
    compacted.push(rec);
  }

  return {
    compacted,
    dropped_records: totalRecords - compacted.length,
    tombstones_kept,
  };
}
''',
                "typescript": '''function compactSegments(
  segments: Array<Array<Record<string, any>>>,
  isBottomLevel: boolean
): Record<string, any> {
  let totalRecords = 0;
  const latestByKey = new Map<string, Record<string, any>>();

  for (const seg of segments) {
    for (const rec of seg) {
      totalRecords += 1;
      const k: string = rec.key;
      latestByKey.set(k, {
        lsn: rec.lsn,
        op: rec.op,
        key: k,
        value: rec.op === "DELETE" ? null : rec.value,
      });
    }
  }

  const keys = Array.from(latestByKey.keys()).sort();
  const compacted: Array<Record<string, any>> = [];
  let tombstones_kept = 0;
  for (const k of keys) {
    const rec = latestByKey.get(k)!;
    if (rec.op === "DELETE") {
      continue;
    }
    compacted.push(rec);
  }

  return {
    compacted,
    dropped_records: totalRecords - compacted.length,
    tombstones_kept,
  };
}
''',
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing MVCC snapshot-diff query engine is pre-loaded in the editor, "
                "but it excludes exact boundary timestamps and misclassifies keys reverted to their original value as modified. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预置一份 MVCC 快照对比查询的初版实现，但它在快照截止时间边界漏掉了 `ts == cutoff` 的记录，并错误地将中间修改后又还原为原值的键标记为 modified。"
                "请先读码并运行样例测试定位失败原因，口头说明后再修复。"
            ),
            "debug_bugs_rubric": [
                "Off-by-one snapshot cutoff: breaks when `rec['ts'] >= cutoff` instead of `rec['ts'] > cutoff`, dropping standalone writes and commits occurring at exact timestamp `ts == t1` or `ts == t2` / 快照截止边界差一：使用 `ts >= cutoff` 而非 `ts > cutoff`，遗漏了恰好发生在 `t1` 或 `t2` 时刻的写入与提交。",
                "Tracks intermediate write events for `modified` instead of comparing final snapshot values: marks any key touched between t1 and t2 as modified even if it was deleted/updated and reverted back to its exact t1 value / modified 误按中间写入记录判定：只要键在 (t1, t2] 期间被写入过就标为 modified，未比较 `snap1[k] != snap2[k]`，导致改回原值的键被误报。",
            ],
            "debug_starter_code": {
                "python": '''def query_mvcc_diff(wal_records: list[dict], t1: int, t2: int) -> dict:
    def snapshot_at(cutoff: int, track_after: int | None = None) -> tuple[dict[str, str], set[str]]:
        kv: dict[str, str] = {}
        active_tx: dict[str, list[dict]] = {}
        touched: set[str] = set()
        for rec in wal_records:
            if rec["ts"] >= cutoff:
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
                            if track_after is not None and rec["ts"] > track_after:
                                touched.add(w["key"])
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
                        if track_after is not None and rec["ts"] > track_after:
                            touched.add(rec["key"])
                    else:
                        kv.pop(rec["key"], None)
        return kv, touched

    snap1, _ = snapshot_at(t1)
    snap2, touched_between = snapshot_at(t2, track_after=t1)

    added = sorted(k for k in snap2 if k not in snap1)
    deleted = sorted(k for k in snap1 if k not in snap2)
    modified = sorted(k for k in snap1 if k in snap2 and k in touched_between)

    return {
        "snapshot_t1": snap1,
        "snapshot_t2": snap2,
        "diff": {
            "added": added,
            "deleted": deleted,
            "modified": modified,
        },
    }
''',
                "javascript": '''function queryMvccDiff(walRecords, t1, t2) {
  function snapshotAt(cutoff, trackAfter) {
    const kv = {};
    const activeTx = new Map();
    const touched = new Set();
    for (const rec of walRecords) {
      if (rec.ts >= cutoff) break;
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
              if (trackAfter !== null && rec.ts > trackAfter) touched.add(w.key);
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
          if (trackAfter !== null && rec.ts > trackAfter) touched.add(rec.key);
        } else {
          delete kv[rec.key];
        }
      }
    }
    return { kv, touched };
  }

  const snap1 = snapshotAt(t1, null).kv;
  const { kv: snap2, touched: touchedBetween } = snapshotAt(t2, t1);
  const added = Object.keys(snap2)
    .filter((k) => !Object.prototype.hasOwnProperty.call(snap1, k))
    .sort();
  const deleted = Object.keys(snap1)
    .filter((k) => !Object.prototype.hasOwnProperty.call(snap2, k))
    .sort();
  const modified = Object.keys(snap1)
    .filter((k) => Object.prototype.hasOwnProperty.call(snap2, k) && touchedBetween.has(k))
    .sort();

  return {
    snapshot_t1: snap1,
    snapshot_t2: snap2,
    diff: { added, deleted, modified },
  };
}
''',
                "typescript": '''function queryMvccDiff(
  walRecords: Array<Record<string, any>>,
  t1: number,
  t2: number
): Record<string, any> {
  function snapshotAt(
    cutoff: number,
    trackAfter: number | null
  ): { kv: Record<string, string>; touched: Set<string> } {
    const kv: Record<string, string> = {};
    const activeTx = new Map<string, Array<Record<string, any>>>();
    const touched = new Set<string>();
    for (const rec of walRecords) {
      if (rec.ts >= cutoff) break;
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
              if (trackAfter !== null && rec.ts > trackAfter) touched.add(w.key);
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
          if (trackAfter !== null && rec.ts > trackAfter) touched.add(rec.key);
        } else {
          delete kv[rec.key];
        }
      }
    }
    return { kv, touched };
  }

  const snap1 = snapshotAt(t1, null).kv;
  const { kv: snap2, touched: touchedBetween } = snapshotAt(t2, t1);
  const added = Object.keys(snap2)
    .filter((k) => !Object.prototype.hasOwnProperty.call(snap1, k))
    .sort();
  const deleted = Object.keys(snap1)
    .filter((k) => !Object.prototype.hasOwnProperty.call(snap2, k))
    .sort();
  const modified = Object.keys(snap1)
    .filter((k) => Object.prototype.hasOwnProperty.call(snap2, k) && touchedBetween.has(k))
    .sort();

  return {
    snapshot_t1: snap1,
    snapshot_t2: snap2,
    diff: { added, deleted, modified },
  };
}
''',
            },
        },
    },
}
