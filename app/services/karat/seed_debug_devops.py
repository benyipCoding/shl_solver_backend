"""Debug & Modify starter-code variants for all 14 DevOps/SRE Karat seed question sets."""
from __future__ import annotations

from typing import Any

DEBUG_VARIANTS_DEVOPS: dict[str, dict[int, dict[str, Any]]] = {
    # =========================================================================
    # 1. devops-incident-alerts-mid
    # =========================================================================
    "devops-incident-alerts-mid": {
        1: {
            "debug_task_note_en": (
                "An existing SLO breach detection script is pre-loaded in the editor, but on-call engineers report false-positive pages on healthy services. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the implementation."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份现有的 SLO 违约检测脚本，但值班工程师反馈它会对健康服务触发误报。"
                "请阅读代码、运行示例测试，口头诊断根本原因，并修复该实现。"
            ),
            "debug_bugs_rubric": [
                "Counts 4xx client responses (status >= 400) as SLO errors instead of counting only 5xx server errors (status >= 500).",
                "Uses an inclusive threshold comparison (>= max_error_rate) instead of strictly greater (> max_error_rate), flagging services sitting exactly at the SLO error budget limit.",
            ],
            "debug_starter_code": {
                "python": r"""def find_slo_breaches(logs: list[list], max_error_rate: float) -> list[str]:
    totals: dict[str, int] = {}
    errors: dict[str, int] = {}
    for svc, status, _ in logs:
        totals[svc] = totals.get(svc, 0) + 1
        if status >= 400:
            errors[svc] = errors.get(svc, 0) + 1
    return sorted(
        svc
        for svc, tot in totals.items()
        if errors.get(svc, 0) / tot >= max_error_rate
    )
""",
                "javascript": r"""function findSloBreaches(logs, maxErrorRate) {
  const totals = new Map();
  const errors = new Map();
  for (const [svc, status] of logs) {
    totals.set(svc, (totals.get(svc) || 0) + 1);
    if (status >= 400) {
      errors.set(svc, (errors.get(svc) || 0) + 1);
    }
  }
  return [...totals.keys()]
    .filter((s) => (errors.get(s) || 0) / totals.get(s) >= maxErrorRate)
    .sort();
}
""",
                "typescript": r"""function findSloBreaches(logs: [string, number, number][], maxErrorRate: number): string[] {
  const totals = new Map<string, number>();
  const errors = new Map<string, number>();
  for (const [svc, status] of logs) {
    totals.set(svc, (totals.get(svc) ?? 0) + 1);
    if (status >= 400) {
      errors.set(svc, (errors.get(svc) ?? 0) + 1);
    }
  }
  return [...totals.keys()]
    .filter((s) => (errors.get(s) ?? 0) / totals.get(s)! >= maxErrorRate)
    .sort();
}
""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing alert deduplication filter is pre-loaded in the editor, but legitimate follow-up alerts are being dropped after noisy bursts. "
                "Read the code, run Sample Tests, explain the cooldown bugs aloud, and fix the implementation."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份告警抑制与去重脚本，但在高频告警风暴后，后续正常告警会被错误丢弃。"
                "请阅读代码、运行示例测试，口头分析冷却窗口缺陷并完成修复。"
            ),
            "debug_bugs_rubric": [
                "Updates last_sent[svc] even when an alert is suppressed, allowing suppressed alerts to keep pushing out the cooldown window.",
                "Uses strict inequality (ts - last_sent[svc] > cooldown_sec) instead of inclusive (>= cooldown_sec), dropping alerts arriving right when cooldown expires.",
            ],
            "debug_starter_code": {
                "python": r"""def suppress_alerts(alerts: list[list], cooldown_sec: int) -> list[str]:
    last_sent: dict[str, int] = {}
    emitted: list[str] = []
    for aid, svc, ts in alerts:
        if svc not in last_sent or ts - last_sent[svc] > cooldown_sec:
            emitted.append(aid)
        last_sent[svc] = ts
    return emitted
""",
                "javascript": r"""function suppressAlerts(alerts, cooldownSec) {
  const lastSent = new Map();
  const emitted = [];
  for (const [aid, svc, ts] of alerts) {
    if (!lastSent.has(svc) || ts - lastSent.get(svc) > cooldownSec) {
      emitted.push(aid);
    }
    lastSent.set(svc, ts);
  }
  return emitted;
}
""",
                "typescript": r"""function suppressAlerts(alerts: [string, string, number][], cooldownSec: number): string[] {
  const lastSent = new Map<string, number>();
  const emitted: string[] = [];
  for (const [aid, svc, ts] of alerts) {
    if (!lastSent.has(svc) || ts - lastSent.get(svc)! > cooldownSec) {
      emitted.push(aid);
    }
    lastSent.set(svc, ts);
  }
  return emitted;
}
""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A legacy root-cause correlation helper is pre-loaded in the editor, but it flags upstream caller services as independent root causes during cascading outages. "
                "Read the code, run Sample Tests, diagnose the dependency traversal bugs aloud, and fix the logic."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份故障根因关联脚本，但在级联故障期间它会把上游调用服务误判为独立根因。"
                "请阅读代码、运行示例测试，口头诊断依赖遍历缺陷并修复逻辑。"
            ),
            "debug_bugs_rubric": [
                "Checks only direct 1-hop neighbors instead of traversing transitive downstream dependencies via DFS/BFS (misses failing dependencies behind healthy intermediate services).",
                "Returns root-cause service names in unsorted order rather than sorting them alphabetically.",
            ],
            "debug_starter_code": {
                "python": r"""def identify_root_causes(failing_services: list[str], dependencies: list[list[str]]) -> list[str]:
    failing = set(failing_services)
    adj: dict[str, list[str]] = {}
    for svc, dep in dependencies:
        adj.setdefault(svc, []).append(dep)

    roots: list[str] = []
    for svc in failing_services:
        direct_deps = adj.get(svc, [])
        if not any(dep in failing for dep in direct_deps):
            if svc not in roots:
                roots.append(svc)
    return roots
""",
                "javascript": r"""function identifyRootCauses(failingServices, dependencies) {
  const failing = new Set(failingServices);
  const adj = new Map();
  for (const [svc, dep] of dependencies) {
    if (!adj.has(svc)) adj.set(svc, []);
    adj.get(svc).push(dep);
  }
  const roots = [];
  for (const svc of failing) {
    const directDeps = adj.get(svc) || [];
    if (!directDeps.some((dep) => failing.has(dep))) {
      roots.push(svc);
    }
  }
  return roots;
}
""",
                "typescript": r"""function identifyRootCauses(failingServices: string[], dependencies: [string, string][]): string[] {
  const failing = new Set<string>(failingServices);
  const adj = new Map<string, string[]>();
  for (const [svc, dep] of dependencies) {
    if (!adj.has(svc)) adj.set(svc, []);
    adj.get(svc)!.push(dep);
  }
  const roots: string[] = [];
  for (const svc of failing) {
    const directDeps = adj.get(svc) || [];
    if (!directDeps.some((dep) => failing.has(dep))) {
      roots.push(svc);
    }
  }
  return roots;
}
""",
            },
        },
    },

    # =========================================================================
    # 2. devops-rolling-deploy-senior
    # =========================================================================
    "devops-rolling-deploy-senior": {
        1: {
            "debug_task_note_en": (
                "An existing deployment manifest validator is pre-loaded in the editor, but CI checks fail because its output shape and error ordering violate downstream expectations. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the validator."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份部署清单校验脚本，但由于输出结构与错误码排序不符合规范，导致 CI 检查失败。"
                "请阅读代码、运行示例测试，口头指出问题根因并修复校验逻辑。"
            ),
            "debug_bugs_rubric": [
                "Includes valid services with empty error lists in the output map instead of omitting fully valid manifests.",
                "Leaves error codes in check execution order instead of sorting each service's error codes alphabetically.",
            ],
            "debug_starter_code": {
                "python": r"""def validate_manifests(manifests: list[dict]) -> dict[str, list[str]]:
    res: dict[str, list[str]] = {}
    for m in manifests:
        errs: list[str] = []
        if m.get("replicas", 0) < 2:
            errs.append("LOW_REPLICAS")
        req, lim = m.get("cpu_request", 0), m.get("cpu_limit", 0)
        if req <= 0 or lim < req:
            errs.append("INVALID_CPU")
        if not m.get("readiness_probe"):
            errs.append("NO_READINESS_PROBE")
        res[m["name"]] = errs
    return res
""",
                "javascript": r"""function validateManifests(manifests) {
  const res = {};
  for (const m of manifests) {
    const errs = [];
    if ((m.replicas || 0) < 2) errs.push("LOW_REPLICAS");
    if ((m.cpu_request || 0) <= 0 || (m.cpu_limit || 0) < (m.cpu_request || 0)) {
      errs.push("INVALID_CPU");
    }
    if (!m.readiness_probe) errs.push("NO_READINESS_PROBE");
    res[m.name] = errs;
  }
  return res;
}
""",
                "typescript": r"""function validateManifests(manifests: any[]): Record<string, string[]> {
  const res: Record<string, string[]> = {};
  for (const m of manifests) {
    const errs: string[] = [];
    if ((m.replicas || 0) < 2) errs.push("LOW_REPLICAS");
    if ((m.cpu_request || 0) <= 0 || (m.cpu_limit || 0) < (m.cpu_request || 0)) {
      errs.push("INVALID_CPU");
    }
    if (!m.readiness_probe) errs.push("NO_READINESS_PROBE");
    res[m.name] = errs;
  }
  return res;
}
""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing rolling-update wave planner is pre-loaded in the editor, but it violates PodDisruptionBudget constraints and over-allocates the final wave. "
                "Read the code, run Sample Tests, diagnose the batching bugs aloud, and fix the planner."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份滚动发布批次规划脚本，但它在发布时会违反最小可用副本约束并在最后一批超额计算副本数。"
                "请阅读代码、运行示例测试，口头诊断批处理逻辑缺陷并完成修复。"
            ),
            "debug_bugs_rubric": [
                "Computes step = max(max_batch, total_replicas - min_available) instead of min(...), violating min_available disruption budget and failing to return [] when total_replicas <= min_available.",
                "Appends full step size on the final wave instead of min(step, rem), causing the sum of waves to exceed total_replicas.",
            ],
            "debug_starter_code": {
                "python": r"""def plan_rollout_waves(total_replicas: int, min_available: int, max_batch: int) -> list[int]:
    if total_replicas <= 0:
        return []
    budget = total_replicas - min_available
    step = max(max_batch, budget)
    if step <= 0:
        return []
    waves: list[int] = []
    rem = total_replicas
    while rem > 0:
        waves.append(step)
        rem -= step
    return waves
""",
                "javascript": r"""function planRolloutWaves(totalReplicas, minAvailable, maxBatch) {
  if (totalReplicas <= 0) return [];
  const budget = totalReplicas - minAvailable;
  const step = Math.max(maxBatch, budget);
  if (step <= 0) return [];
  const waves = [];
  let rem = totalReplicas;
  while (rem > 0) {
    waves.push(step);
    rem -= step;
  }
  return waves;
}
""",
                "typescript": r"""function planRolloutWaves(totalReplicas: number, minAvailable: number, maxBatch: number): number[] {
  if (totalReplicas <= 0) return [];
  const budget = totalReplicas - minAvailable;
  const step = Math.max(maxBatch, budget);
  if (step <= 0) return [];
  const waves: number[] = [];
  let rem = totalReplicas;
  while (rem > 0) {
    waves.push(step);
    rem -= step;
  }
  return waves;
}
""",
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing multi-AZ pod scheduler is pre-loaded in the editor, but pods are bunching onto the largest availability zone instead of spreading evenly. "
                "Read the code, run Sample Tests, diagnose the placement and capacity-check bugs aloud, and fix the scheduler."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份多可用区 Pod 调度脚本，但当前调度会把副本集中到容量最大的可用区，未能实现均衡分散。"
                "请阅读代码、运行示例测试，口头分析调度优先级与容量校验缺陷并修复代码。"
            ),
            "debug_bugs_rubric": [
                "Selects the next AZ purely by highest remaining capacity (-rem[az], az) instead of prioritizing fewest placed pods first (placed[az], -rem[az], az).",
                "Initializes placed lazily so AZs with 0 placed pods are omitted from the output map.",
                "Fails to check upfront whether total positive cluster capacity < replicas and return {} instead of a partial placement.",
            ],
            "debug_starter_code": {
                "python": r"""def schedule_pods(az_capacity: dict[str, int], replicas: int) -> dict[str, int]:
    placed: dict[str, int] = {}
    rem = {az: max(0, v) for az, v in az_capacity.items()}
    for _ in range(replicas):
        eligible = [az for az in az_capacity if rem[az] > 0]
        if not eligible:
            break
        best = min(eligible, key=lambda az: (-rem[az], az))
        placed[best] = placed.get(best, 0) + 1
        rem[best] -= 1
    return placed
""",
                "javascript": r"""function schedulePods(azCapacity, replicas) {
  const keys = Object.keys(azCapacity);
  const placed = {};
  const rem = {};
  for (const k of keys) {
    rem[k] = Math.max(0, azCapacity[k]);
  }
  for (let i = 0; i < replicas; i++) {
    const eligible = keys.filter((k) => rem[k] > 0);
    if (!eligible.length) break;
    eligible.sort((a, b) => rem[b] - rem[a] || a.localeCompare(b));
    const best = eligible[0];
    placed[best] = (placed[best] || 0) + 1;
    rem[best]--;
  }
  return placed;
}
""",
                "typescript": r"""function schedulePods(azCapacity: Record<string, number>, replicas: number): Record<string, number> {
  const keys = Object.keys(azCapacity);
  const placed: Record<string, number> = {};
  const rem: Record<string, number> = {};
  for (const k of keys) {
    rem[k] = Math.max(0, azCapacity[k]);
  }
  for (let i = 0; i < replicas; i++) {
    const eligible = keys.filter((k) => rem[k] > 0);
    if (!eligible.length) break;
    eligible.sort((a, b) => rem[b] - rem[a] || a.localeCompare(b));
    const best = eligible[0];
    placed[best] = (placed[best] || 0) + 1;
    rem[best]--;
  }
  return placed;
}
""",
            },
        },
    },

    # =========================================================================
    # 3. devops-access-log-junior
    # =========================================================================
    "devops-access-log-junior": {
        1: {
            "debug_task_note_en": (
                "An existing access-log status classifier is pre-loaded in the editor, but it miscounts padded log entries and corrupted status codes. "
                "Read the code, run Sample Tests, diagnose the parsing and validation bugs aloud, and fix the implementation."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份访问日志状态码统计脚本，但它对多余空格的日志行及非法状态码统计不准确。"
                "请阅读代码、运行示例测试，口头诊断解析与校验漏洞并修复实现。"
            ),
            "debug_bugs_rubric": [
                "Splits each line on a single space (' ') instead of arbitrary whitespace, dropping valid log lines containing consecutive spaces between columns.",
                "Fails to validate upper bound status <= 599, misclassifying out-of-range codes such as 999 into the '5xx' bucket.",
            ],
            "debug_starter_code": {
                "python": r"""def count_status_classes(log_lines: list[str]) -> dict[str, int]:
    counts = {"2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0}
    for line in log_lines:
        if not isinstance(line, str):
            continue
        parts = line.strip().split(" ")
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
        if status < 100:
            continue
        if 200 <= status <= 299:
            counts["2xx"] += 1
        elif 300 <= status <= 399:
            counts["3xx"] += 1
        elif 400 <= status <= 499:
            counts["4xx"] += 1
        elif status >= 500:
            counts["5xx"] += 1
    return counts
""",
                "javascript": r"""function countStatusClasses(logLines) {
  const counts = { "2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0 };
  const digitsRe = /^\d+$/;
  for (const line of logLines) {
    if (typeof line !== "string") continue;
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(" ");
    if (parts.length !== 6) continue;
    const [tsStr, ip, method, path, statusStr, latStr] = parts;
    if (!digitsRe.test(tsStr) || !digitsRe.test(statusStr) || !digitsRe.test(latStr)) continue;
    if (!ip || !method || !path.startsWith("/")) continue;
    const status = Number(statusStr);
    if (status < 100) continue;
    if (status >= 200 && status <= 299) counts["2xx"] += 1;
    else if (status >= 300 && status <= 399) counts["3xx"] += 1;
    else if (status >= 400 && status <= 499) counts["4xx"] += 1;
    else if (status >= 500) counts["5xx"] += 1;
  }
  return counts;
}
""",
                "typescript": r"""function countStatusClasses(logLines: string[]): Record<string, number> {
  const counts: Record<string, number> = { "2xx": 0, "3xx": 0, "4xx": 0, "5xx": 0 };
  const digitsRe = /^\d+$/;
  for (const line of logLines) {
    if (typeof line !== "string") continue;
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(" ");
    if (parts.length !== 6) continue;
    const [tsStr, ip, method, path, statusStr, latStr] = parts;
    if (!digitsRe.test(tsStr) || !digitsRe.test(statusStr) || !digitsRe.test(latStr)) continue;
    if (!ip || !method || !path.startsWith("/")) continue;
    const status = Number(statusStr);
    if (status < 100) continue;
    if (status >= 200 && status <= 299) counts["2xx"] += 1;
    else if (status >= 300 && status <= 399) counts["3xx"] += 1;
    else if (status >= 400 && status <= 499) counts["4xx"] += 1;
    else if (status >= 500) counts["5xx"] += 1;
  }
  return counts;
}
""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing top-error-endpoint ranking script is pre-loaded in the editor, but SRE dashboards show wrong max latencies and missing routes. "
                "Read the code, run Sample Tests, explain the aggregation and tie-breaking bugs aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份高错误率接口排行脚本，但监控面板显示其最大延迟数值异常且遗漏了部分路由。"
                "请阅读代码、运行示例测试，口头分析聚合与排序逻辑缺陷并完成修复。"
            ),
            "debug_bugs_rubric": [
                "Updates max_latency_ms only on 5xx responses instead of tracking the maximum latency across all valid requests to that path.",
                "Filters out endpoints with errors_5xx == 0 before slicing top_k, even when top_k has remaining slots.",
                "Sorts only by (-errors_5xx, path), omitting -max_latency_ms as the secondary tie-breaker.",
            ],
            "debug_starter_code": {
                "python": r"""def top_error_endpoints(log_lines: list[str], top_k: int) -> list[dict]:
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
                "max_latency_ms": 0,
            }
            stats[path] = entry
        entry["total"] += 1
        if 500 <= status <= 599:
            entry["errors_5xx"] += 1
            if latency > entry["max_latency_ms"]:
                entry["max_latency_ms"] = latency

    eligible = [item for item in stats.values() if item["errors_5xx"] > 0]
    ordered = sorted(eligible, key=lambda item: (-item["errors_5xx"], item["path"]))
    return ordered[:top_k]
""",
                "javascript": r"""function topErrorEndpoints(logLines, topK) {
  if (topK <= 0) return [];
  const digitsRe = /^\d+$/;
  const stats = new Map();
  for (const line of logLines) {
    if (typeof line !== "string") continue;
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(/\s+/);
    if (parts.length !== 6) continue;
    const [tsStr, ip, method, path, statusStr, latStr] = parts;
    if (!digitsRe.test(tsStr) || !digitsRe.test(statusStr) || !digitsRe.test(latStr)) continue;
    if (!ip || !method || !path.startsWith("/")) continue;
    const status = Number(statusStr);
    if (status < 100 || status > 599) continue;
    const latency = Number(latStr);
    let entry = stats.get(path);
    if (!entry) {
      entry = { path, total: 0, errors_5xx: 0, max_latency_ms: 0 };
      stats.set(path, entry);
    }
    entry.total += 1;
    if (status >= 500 && status <= 599) {
      entry.errors_5xx += 1;
      if (latency > entry.max_latency_ms) entry.max_latency_ms = latency;
    }
  }
  const eligible = Array.from(stats.values()).filter((item) => item.errors_5xx > 0);
  const ordered = eligible.sort((a, b) => {
    if (b.errors_5xx !== a.errors_5xx) return b.errors_5xx - a.errors_5xx;
    return a.path < b.path ? -1 : a.path > b.path ? 1 : 0;
  });
  return ordered.slice(0, topK);
}
""",
                "typescript": r"""function topErrorEndpoints(
  logLines: string[],
  topK: number
): { path: string; total: number; errors_5xx: number; max_latency_ms: number }[] {
  if (topK <= 0) return [];
  const digitsRe = /^\d+$/;
  const stats = new Map<
    string,
    { path: string; total: number; errors_5xx: number; max_latency_ms: number }
  >();
  for (const line of logLines) {
    if (typeof line !== "string") continue;
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(/\s+/);
    if (parts.length !== 6) continue;
    const [tsStr, ip, method, path, statusStr, latStr] = parts;
    if (!digitsRe.test(tsStr) || !digitsRe.test(statusStr) || !digitsRe.test(latStr)) continue;
    if (!ip || !method || !path.startsWith("/")) continue;
    const status = Number(statusStr);
    if (status < 100 || status > 599) continue;
    const latency = Number(latStr);
    let entry = stats.get(path);
    if (!entry) {
      entry = { path, total: 0, errors_5xx: 0, max_latency_ms: 0 };
      stats.set(path, entry);
    }
    entry.total += 1;
    if (status >= 500 && status <= 599) {
      entry.errors_5xx += 1;
      if (latency > entry.max_latency_ms) entry.max_latency_ms = latency;
    }
  }
  const eligible = Array.from(stats.values()).filter((item) => item.errors_5xx > 0);
  const ordered = eligible.sort((a, b) => {
    if (b.errors_5xx !== a.errors_5xx) return b.errors_5xx - a.errors_5xx;
    return a.path < b.path ? -1 : a.path > b.path ? 1 : 0;
  });
  return ordered.slice(0, topK);
}
""",
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing burst-detection script for suspicious client IPs is pre-loaded in the editor, but it misses out-of-order and boundary traffic bursts. "
                "Read the code, run Sample Tests, diagnose the sliding-window bugs aloud, and fix the implementation."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份可疑 IP 突发流量检测脚本，但它在日志乱序或临界时间窗口下会漏检。"
                "请阅读代码、运行示例测试，口头分析滑动窗口的边界与排序缺陷并修复实现。"
            ),
            "debug_bugs_rubric": [
                "Does not sort each IP's timestamp list before running the sliding window, failing when access logs arrive out of chronological order.",
                "Shrinks the window when ts - timestamps[left] >= window_sec instead of > window_sec, treating [t - window_sec, t] as exclusive and missing exact-boundary and zero-width bursts.",
                "Omits alphabetical sorting on the final list of flagged IP addresses.",
            ],
            "debug_starter_code": {
                "python": r"""def detect_suspicious_ips(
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
        left = 0
        for right, ts in enumerate(timestamps):
            while left < right and ts - timestamps[left] >= window_sec:
                left += 1
            if right - left + 1 >= threshold:
                flagged.append(ip)
                break
    return flagged
""",
                "javascript": r"""function detectSuspiciousIps(logLines, windowSec, threshold) {
  if (threshold <= 0 || windowSec < 0) return [];
  const digitsRe = /^\d+$/;
  const byIp = new Map();
  for (const line of logLines) {
    if (typeof line !== "string") continue;
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(/\s+/);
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
    let left = 0;
    for (let right = 0; right < timestamps.length; right++) {
      while (left < right && timestamps[right] - timestamps[left] >= windowSec) {
        left += 1;
      }
      if (right - left + 1 >= threshold) {
        flagged.push(ip);
        break;
      }
    }
  }
  return flagged;
}
""",
                "typescript": r"""function detectSuspiciousIps(
  logLines: string[],
  windowSec: number,
  threshold: number
): string[] {
  if (threshold <= 0 || windowSec < 0) return [];
  const digitsRe = /^\d+$/;
  const byIp = new Map<string, number[]>();
  for (const line of logLines) {
    if (typeof line !== "string") continue;
    const trimmed = line.trim();
    if (!trimmed) continue;
    const parts = trimmed.split(/\s+/);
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
    let left = 0;
    for (let right = 0; right < timestamps.length; right++) {
      while (left < right && timestamps[right] - timestamps[left] >= windowSec) {
        left += 1;
      }
      if (right - left + 1 >= threshold) {
        flagged.push(ip);
        break;
      }
    }
  }
  return flagged;
}
""",
            },
        },
    },

    # =========================================================================
    # 4. devops-docker-compose-junior
    # =========================================================================
    "devops-docker-compose-junior": {
        1: {
            "debug_task_note_en": (
                "An existing Docker Compose linter is pre-loaded in the editor, but it silently misses host-port collisions and blank required secrets during pre-deploy checks. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the linter."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份 Docker Compose 配置校验脚本，但它在部署前检查中会漏报宿主机端口冲突以及值为空的必填环境变量。"
                "请阅读代码、运行示例测试，口头诊断问题原因并修复校验脚本。"
            ),
            "debug_bugs_rubric": [
                "Extracts the container port (right side of 'HOST:CONTAINER') instead of the host port (left side), missing host-port conflicts when container ports differ.",
                "Treats empty string ('') environment values as configured instead of reporting them as missing_env.",
            ],
            "debug_starter_code": {
                "python": r"""def validate_compose_config(services: dict[str, dict]) -> dict:
    port_owners: dict[str, set[str]] = {}
    missing_env: dict[str, list[str]] = {}

    for svc_name, cfg in services.items():
        for mapping in cfg.get("ports") or []:
            host_port = str(mapping).split(":")[-1].strip()
            if host_port:
                port_owners.setdefault(host_port, set()).add(svc_name)

        env = cfg.get("env") or {}
        missing: set[str] = set()
        for key in cfg.get("required_env") or []:
            if key not in env or env[key] is None:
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
                "javascript": r"""function validateComposeConfig(services) {
  const portOwners = new Map();
  const missingEnv = {};

  for (const [svcName, cfg] of Object.entries(services)) {
    const ports = (cfg && cfg.ports) || [];
    for (const mapping of ports) {
      const pieces = String(mapping).split(":");
      const hostPort = pieces[pieces.length - 1].trim();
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
      if (!hasKey || val === null || val === undefined) {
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
                "typescript": r"""function validateComposeConfig(
  services: Record<string, Record<string, any>>
): { port_conflicts: Record<string, string[]>; missing_env: Record<string, string[]> } {
  const portOwners = new Map<string, Set<string>>();
  const missingEnv: Record<string, string[]> = {};

  for (const [svcName, cfg] of Object.entries(services)) {
    const ports: string[] = (cfg && cfg.ports) || [];
    for (const mapping of ports) {
      const pieces = String(mapping).split(":");
      const hostPort = pieces[pieces.length - 1].trim();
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
      if (!hasKey || val === null || val === undefined) {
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
        },
        2: {
            "debug_task_note_en": (
                "An existing host resource auditor is pre-loaded in the editor, but it approves stacks with capped services and rejects services sitting right on their quota. "
                "Read the code, run Sample Tests, diagnose the resource-boundary bugs aloud, and fix the auditor."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份宿主机资源审计脚本，但它会放行超出单服务上限的栈配置，却误判刚好达到配额边界的服务。"
                "请阅读代码、运行示例测试，口头分析资源上限判定缺陷并修复脚本。"
            ),
            "debug_bugs_rubric": [
                "Computes fits solely from aggregate host_limits without requiring exceeding_services to be empty.",
                "Uses >= instead of > when checking per_service_cap, falsely flagging services exactly at the allowed CPU/memory cap.",
                "Uses a truthy fallback (replicas || 1) so an explicit replicas=0 is mistakenly counted as 1 replica.",
            ],
            "debug_starter_code": {
                "python": r"""def audit_host_resources(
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
        replicas = cfg.get("replicas") or 1
        svc_cpu = cfg.get("cpu_millicores", 0) * replicas
        svc_mem = cfg.get("memory_mb", 0) * replicas
        total_cpu += svc_cpu
        total_mem += svc_mem
        if svc_cpu >= cap_cpu or svc_mem >= cap_mem:
            exceeding.append(svc_name)

    exceeding.sort()
    fits = (
        total_cpu <= host_limits["cpu_millicores"]
        and total_mem <= host_limits["memory_mb"]
    )
    return {
        "fits": fits,
        "total_cpu_millicores": total_cpu,
        "total_memory_mb": total_mem,
        "exceeding_services": exceeding,
    }
""",
                "javascript": r"""function auditHostResources(services, hostLimits, perServiceCap) {
  let totalCpu = 0;
  let totalMem = 0;
  const exceeding = [];

  for (const [svcName, cfg] of Object.entries(services)) {
    const replicas = (cfg && cfg.replicas) || 1;
    const svcCpu = ((cfg && cfg.cpu_millicores) || 0) * replicas;
    const svcMem = ((cfg && cfg.memory_mb) || 0) * replicas;
    totalCpu += svcCpu;
    totalMem += svcMem;
    if (svcCpu >= perServiceCap.cpu_millicores || svcMem >= perServiceCap.memory_mb) {
      exceeding.push(svcName);
    }
  }

  exceeding.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  const fits =
    totalCpu <= hostLimits.cpu_millicores &&
    totalMem <= hostLimits.memory_mb;

  return {
    fits,
    total_cpu_millicores: totalCpu,
    total_memory_mb: totalMem,
    exceeding_services: exceeding,
  };
}
""",
                "typescript": r"""function auditHostResources(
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
    const replicas: number = Number((cfg && cfg.replicas) || 1);
    const svcCpu = Number((cfg && cfg.cpu_millicores) || 0) * replicas;
    const svcMem = Number((cfg && cfg.memory_mb) || 0) * replicas;
    totalCpu += svcCpu;
    totalMem += svcMem;
    if (svcCpu >= perServiceCap.cpu_millicores || svcMem >= perServiceCap.memory_mb) {
      exceeding.push(svcName);
    }
  }

  exceeding.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  const fits =
    totalCpu <= hostLimits.cpu_millicores &&
    totalMem <= hostLimits.memory_mb;

  return {
    fits,
    total_cpu_millicores: totalCpu,
    total_memory_mb: totalMem,
    exceeding_services: exceeding,
  };
}
""",
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing service startup-wave planner is pre-loaded in the editor, but it outputs partial boot plans even when a circular dependency makes the stack unbootable. "
                "Read the code, run Sample Tests, diagnose the dependency-graph bugs aloud, and fix the planner."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份服务启动波次规划脚本，但在存在循环依赖导致栈无法启动时，它仍会返回不完整的启动波次。"
                "请阅读代码、运行示例测试，口头分析依赖图处理缺陷并修复实现。"
            ),
            "debug_bugs_rubric": [
                "Omits the cycle check (scheduled != len(services)), returning partial waves instead of [] when some services are stuck in a dependency cycle.",
                "Does not deduplicate each service's depends_on list before incrementing in_degree, causing duplicate dependency entries to over-count in-degrees.",
            ],
            "debug_starter_code": {
                "python": r"""def plan_startup_waves(services: dict[str, dict]) -> list[list[str]]:
    if not services:
        return []

    in_degree: dict[str, int] = {svc: 0 for svc in services}
    dependents: dict[str, list[str]] = {svc: [] for svc in services}

    for svc, cfg in services.items():
        deps = (cfg or {}).get("depends_on") or []
        for dep in deps:
            if dep not in services:
                return []
            in_degree[svc] += 1
            dependents[dep].append(svc)

    waves: list[list[str]] = []
    ready = sorted(svc for svc, deg in in_degree.items() if deg == 0)

    while ready:
        waves.append(ready)
        next_ready: list[str] = []
        for svc in ready:
            for child in dependents[svc]:
                in_degree[child] -= 1
                if in_degree[child] == 0:
                    next_ready.append(child)
        next_ready.sort()
        ready = next_ready

    return waves
""",
                "javascript": r"""function planStartupWaves(services) {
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
    const deps = cfg.depends_on || [];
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

  while (ready.length > 0) {
    waves.push(ready);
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

  return waves;
}
""",
                "typescript": r"""function planStartupWaves(services: Record<string, Record<string, any>>): string[][] {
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
    for (const dep of depList) {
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

  while (ready.length > 0) {
    waves.push(ready);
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

  return waves;
}
""",
            },
        },
    },

    # =========================================================================
    # 5. devops-cron-backup-junior
    # =========================================================================
    "devops-cron-backup-junior": {
        1: {
            "debug_task_note_en": (
                "An existing nightly backup checksum auditor is pre-loaded in the editor, but it flags valid backups as corrupted whenever hex casing or whitespace differs. "
                "Read the code, run Sample Tests, diagnose the comparison bugs aloud, and fix the auditor."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份定时备份校验和审计脚本，但每当哈希大小写或空白字符不同时，它就会把有效备份误报为损坏。"
                "请阅读代码、运行示例测试，口头诊断校验缺陷并修复脚本。"
            ),
            "debug_bugs_rubric": [
                "Compares expected and actual SHA-256 checksums without trimming whitespace or normalizing case (.strip().lower()).",
                "Classifies empty or whitespace-only storage checksum values as 'corrupted' instead of 'missing'.",
            ],
            "debug_starter_code": {
                "python": r"""def audit_backup_checksums(
    manifests: list[dict], storage_files: dict[str, str]
) -> dict[str, list[str]]:
    valid: list[str] = []
    corrupted: list[str] = []
    missing: list[str] = []

    for entry in manifests:
        bid = entry["id"]
        expected = str(entry["sha256"])
        raw_actual = storage_files.get(bid)
        if raw_actual is None:
            missing.append(bid)
        elif str(raw_actual) == expected:
            valid.append(bid)
        else:
            corrupted.append(bid)

    valid.sort()
    corrupted.sort()
    missing.sort()
    return {"valid": valid, "corrupted": corrupted, "missing": missing}
""",
                "javascript": r"""function auditBackupChecksums(manifests, storageFiles) {
  const valid = [];
  const corrupted = [];
  const missing = [];

  for (const entry of manifests) {
    const bid = entry.id;
    const expected = String(entry.sha256);
    const hasFile = Object.prototype.hasOwnProperty.call(storageFiles, bid);
    const rawActual = hasFile ? storageFiles[bid] : null;
    if (rawActual === null || rawActual === undefined) {
      missing.push(bid);
    } else if (String(rawActual) === expected) {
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
                "typescript": r"""function auditBackupChecksums(
  manifests: { id: string; sha256: string }[],
  storageFiles: Record<string, string | null>
): { valid: string[]; corrupted: string[]; missing: string[] } {
  const valid: string[] = [];
  const corrupted: string[] = [];
  const missing: string[] = [];

  for (const entry of manifests) {
    const bid = entry.id;
    const expected = String(entry.sha256);
    const hasFile = Object.prototype.hasOwnProperty.call(storageFiles, bid);
    const rawActual = hasFile ? storageFiles[bid] : null;
    if (rawActual === null || rawActual === undefined) {
      missing.push(bid);
    } else if (String(rawActual) === expected) {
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
        },
        2: {
            "debug_task_note_en": (
                "An existing GFS snapshot-retention script is pre-loaded in the editor, but it keeps the wrong monthly backups and retains extra months beyond policy. "
                "Read the code, run Sample Tests, explain the retention bugs aloud, and fix the implementation."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份快照保留策略清理脚本，但它会保留错误的月度快照，并在日/月策略重叠时多保留额外月份。"
                "请阅读代码、运行示例测试，口头诊断保留逻辑缺陷并修复代码。"
            ),
            "debug_bugs_rubric": [
                "Scans only snapshots remaining after daily retention (ordered[keep_daily:]) when selecting monthly slots, pulling in extra older months instead of letting an already-kept daily snapshot satisfy its month's slot.",
                "Overwrites latest_by_month[month] unconditionally while iterating newest-to-oldest, selecting the earliest snapshot in each month rather than the latest.",
            ],
            "debug_starter_code": {
                "python": r"""def find_expired_snapshots(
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
        remaining = ordered[keep_daily:] if keep_daily > 0 else ordered
        latest_by_month: dict[str, dict] = {}
        for snap in remaining:
            month = snap["date"][:7]
            latest_by_month[month] = snap
        recent_months = sorted(latest_by_month.keys(), reverse=True)[:keep_monthly]
        for month in recent_months:
            kept.add(latest_by_month[month]["id"])

    return sorted(snap["id"] for snap in snapshots if snap["id"] not in kept)
""",
                "javascript": r"""function findExpiredSnapshots(snapshots, keepDaily, keepMonthly) {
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
    const remaining = keepDaily > 0 ? ordered.slice(keepDaily) : ordered;
    const latestByMonth = new Map();
    for (const snap of remaining) {
      const month = snap.date.slice(0, 7);
      latestByMonth.set(month, snap);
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
                "typescript": r"""function findExpiredSnapshots(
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
    const remaining = keepDaily > 0 ? ordered.slice(keepDaily) : ordered;
    const latestByMonth = new Map<string, { id: string; date: string; created_ts: number }>();
    for (const snap of remaining) {
      const month = snap.date.slice(0, 7);
      latestByMonth.set(month, snap);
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
        },
        3: {
            "debug_task_note_en": (
                "An existing emergency disk-reclamation script is pre-loaded in the editor, but it over-deletes recent snapshots and fails to signal impossible targets. "
                "Read the code, run Sample Tests, diagnose the pruning bugs aloud, and fix the implementation."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份磁盘空间紧急回收脚本，但它在达标后仍继续删除较新的快照，且在无法达标时未返回空信号。"
                "请阅读代码、运行示例测试，口头分析清理逻辑缺陷并完成修复。"
            ),
            "debug_bugs_rubric": [
                "Does not stop deleting once total_used <= limit, pruning all remaining unpinned snapshots unnecessarily.",
                "Returns the partial deleted list instead of None/null when deleting all unpinned snapshots still leaves total_used > limit.",
                "Uses target_used_gb directly instead of min(capacity_gb, target_used_gb) as the effective limit.",
            ],
            "debug_starter_code": {
                "python": r"""def reclaim_disk_space(
    snapshots: list[dict], capacity_gb: int, target_used_gb: int
) -> list[str] | None:
    limit = target_used_gb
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
    deleted.sort()
    return deleted
""",
                "javascript": r"""function reclaimDiskSpace(snapshots, capacityGb, targetUsedGb) {
  const limit = targetUsedGb;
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
  }
  deleted.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return deleted;
}
""",
                "typescript": r"""function reclaimDiskSpace(
  snapshots: { id: string; size_gb: number; created_ts: number; pinned: boolean }[],
  capacityGb: number,
  targetUsedGb: number
): string[] | null {
  const limit = targetUsedGb;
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
  }
  deleted.sort((a, b) => (a < b ? -1 : a > b ? 1 : 0));
  return deleted;
}
""",
            },
        },
    },

    # =========================================================================
    # 6. devops-ssl-dns-audit-junior
    # =========================================================================
    "devops-ssl-dns-audit-junior": {
        1: {
            "debug_task_note_en": (
                "An existing TLS certificate expiry scanner is pre-loaded in the editor, but certs expiring today or right on SLA warning boundaries are being placed in the wrong alert tier. "
                "Read the code, run Sample Tests, diagnose the boundary bugs aloud, and fix the scanner."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份 TLS 证书过期扫描脚本，但当天过期或刚好处于 SLA 告警边界的证书会被分到错误的告警级别。"
                "请阅读代码、运行示例测试，口头诊断阈值与排序缺陷并完成修复。"
            ),
            "debug_bugs_rubric": [
                "Uses strict < comparisons (days_left < 0, < 7, < 30) instead of inclusive <= thresholds, misclassifying exact boundary values (0, 7, and 30 days left).",
                "Omits sorting domain names alphabetically inside each output bucket.",
            ],
            "debug_starter_code": {
                "python": r"""def scan_cert_expiry(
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
        if days_left < 0:
            buckets["expired"].append(domain)
        elif days_left < 7:
            buckets["critical"].append(domain)
        elif days_left < 30:
            buckets["warning"].append(domain)
        else:
            buckets["healthy"].append(domain)

    return buckets
""",
                "javascript": r"""function scanCertExpiry(certificates, nowDay) {
  const buckets = { expired: [], critical: [], warning: [], healthy: [] };
  for (const cert of certificates) {
    const daysLeft = cert.expires_day - nowDay;
    if (daysLeft < 0) buckets.expired.push(cert.domain);
    else if (daysLeft < 7) buckets.critical.push(cert.domain);
    else if (daysLeft < 30) buckets.warning.push(cert.domain);
    else buckets.healthy.push(cert.domain);
  }
  return buckets;
}
""",
                "typescript": r"""function scanCertExpiry(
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
    if (daysLeft < 0) buckets.expired.push(cert.domain);
    else if (daysLeft < 7) buckets.critical.push(cert.domain);
    else if (daysLeft < 30) buckets.warning.push(cert.domain);
    else buckets.healthy.push(cert.domain);
  }

  return buckets;
}
""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing DNS drift-audit script is pre-loaded in the editor, but it reports noisy false mismatches on FQDN records while silently ignoring TTL drift. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the auditor."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份 DNS 记录漂移审计脚本，但它会对大小写或带末尾点号的 FQDN 误报不匹配，却漏报 TTL 漂移。"
                "请阅读代码、运行示例测试，口头指出缺陷根因并修复审计逻辑。"
            ),
            "debug_bugs_rubric": [
                "Compares DNS record values literally without trimming whitespace, stripping trailing '.' characters, or normalizing case.",
                "Omits TTL comparison (desired.ttl != live.ttl), failing to detect records whose value matches but TTL has drifted.",
            ],
            "debug_starter_code": {
                "python": r"""def audit_dns_records(
    desired_records: dict[str, dict], live_records: dict[str, dict]
) -> dict[str, list[str]]:
    missing: list[str] = []
    mismatch: list[str] = []
    extra: list[str] = []

    for key, desired in desired_records.items():
        if key not in live_records:
            missing.append(key)
        else:
            live = live_records[key]
            if str(desired["value"]) != str(live["value"]):
                mismatch.append(key)

    for key in live_records:
        if key not in desired_records:
            extra.append(key)

    missing.sort()
    mismatch.sort()
    extra.sort()
    return {"missing": missing, "mismatch": mismatch, "extra": extra}
""",
                "javascript": r"""function auditDnsRecords(desiredRecords, liveRecords) {
  const missing = [];
  const mismatch = [];
  const extra = [];

  for (const [key, desired] of Object.entries(desiredRecords)) {
    if (!Object.prototype.hasOwnProperty.call(liveRecords, key)) {
      missing.push(key);
    } else {
      const live = liveRecords[key];
      if (String(desired.value) !== String(live.value)) {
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
                "typescript": r"""function auditDnsRecords(
  desiredRecords: Record<string, { value: string; ttl: number }>,
  liveRecords: Record<string, { value: string; ttl: number }>
): { missing: string[]; mismatch: string[]; extra: string[] } {
  const missing: string[] = [];
  const mismatch: string[] = [];
  const extra: string[] = [];

  for (const [key, desired] of Object.entries(desiredRecords)) {
    if (!Object.prototype.hasOwnProperty.call(liveRecords, key)) {
      missing.push(key);
    } else {
      const live = liveRecords[key];
      if (String(desired.value) !== String(live.value)) {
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
        },
        3: {
            "debug_task_note_en": (
                "An existing ACME certificate renewal batcher is pre-loaded in the editor, but already-expired certs and boundary renewals are getting skipped, and tie-breaking is unstable. "
                "Read the code, run Sample Tests, diagnose the filtering and sorting bugs aloud, and fix the batcher."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份证书续期分批调度脚本，但它会漏掉已过期及刚好剩 30 天的证书，且同剩余天数下域名排序不稳定。"
                "请阅读代码、运行示例测试，口头分析筛选与排序缺陷并修复实现。"
            ),
            "debug_bugs_rubric": [
                "Filters with 0 < days_left < 30 instead of days_left <= 30, skipping already-expired certs (days_left <= 0) and certs expiring in exactly 30 days.",
                "Sorts eligible renewals only by days_left ascending without breaking ties alphabetically by domain name.",
            ],
            "debug_starter_code": {
                "python": r"""def schedule_cert_renewals(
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
        if 0 < days_left < 30 and domain in valid_set:
            eligible.append((days_left, domain))

    eligible.sort(key=lambda item: item[0])
    domains = [domain for _, domain in eligible]
    return [
        domains[i : i + max_per_batch]
        for i in range(0, len(domains), max_per_batch)
    ]
""",
                "javascript": r"""function scheduleCertRenewals(certificates, nowDay, validDnsDomains, maxPerBatch) {
  if (maxPerBatch <= 0) return [];
  const validSet = new Set(validDnsDomains);
  const eligible = [];
  for (const cert of certificates) {
    const daysLeft = cert.expires_day - nowDay;
    if (daysLeft > 0 && daysLeft < 30 && validSet.has(cert.domain)) {
      eligible.push({ daysLeft, domain: cert.domain });
    }
  }
  eligible.sort((a, b) => a.daysLeft - b.daysLeft);
  const domains = eligible.map((item) => item.domain);
  const batches = [];
  for (let i = 0; i < domains.length; i += maxPerBatch) {
    batches.push(domains.slice(i, i + maxPerBatch));
  }
  return batches;
}
""",
                "typescript": r"""function scheduleCertRenewals(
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
    if (daysLeft > 0 && daysLeft < 30 && validSet.has(cert.domain)) {
      eligible.push({ daysLeft, domain: cert.domain });
    }
  }
  eligible.sort((a, b) => a.daysLeft - b.daysLeft);
  const domains = eligible.map((item) => item.domain);
  const batches: string[][] = [];
  for (let i = 0; i < domains.length; i += maxPerBatch) {
    batches.push(domains.slice(i, i + maxPerBatch));
  }
  return batches;
}
""",
            },
        },
    },

    # =========================================================================
    # 7. devops-env-config-junior
    # =========================================================================
    "devops-env-config-junior": {
        1: {
            "debug_task_note_en": (
                "An existing layered environment-config loader is pre-loaded in the editor, but overridden base variables still report as missing and list overrides duplicate entries instead of resolving cleanly. "
                "Read the code, run Sample Tests, diagnose the merge and interpolation bugs aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份多层环境配置合并与变量替换脚本，但已被覆盖的基础占位符仍会报错缺失，且列表项合并与占位符替换异常。"
                "请阅读代码、运行示例测试，口头诊断合并与解析顺序缺陷并完成修复。"
            ),
            "debug_bugs_rubric": [
                "Resolves ${VAR} placeholders per layer before merging layers, causing overridden base placeholders to be falsely reported in missing_vars.",
                "Concatenates lists across layers instead of replacing them wholesale with the later layer's list.",
                "Skips recursing into list items during placeholder resolution, leaving string placeholders inside arrays unresolved.",
            ],
            "debug_starter_code": {
                "python": r"""import copy
import re

_VAR_RE = re.compile(r"\$\{([A-Za-z0-9_]+)\}")


def merge_and_resolve_config(layers: list[dict], env_vars: dict[str, str]) -> dict:
    missing: set[str] = set()

    def resolve(val):
        if isinstance(val, dict):
            return {k: resolve(v) for k, v in val.items()}
        if isinstance(val, str):
            def repl(match: re.Match) -> str:
                name = match.group(1)
                if name in env_vars:
                    return str(env_vars[name])
                missing.add(name)
                return match.group(0)
            return _VAR_RE.sub(repl, val)
        return copy.deepcopy(val)

    def deep_merge(base: dict, override: dict) -> dict:
        out = copy.deepcopy(base)
        for k, v in override.items():
            if k in out and isinstance(out[k], dict) and isinstance(v, dict):
                out[k] = deep_merge(out[k], v)
            elif k in out and isinstance(out[k], list) and isinstance(v, list):
                out[k] = copy.deepcopy(out[k]) + copy.deepcopy(v)
            else:
                out[k] = copy.deepcopy(v)
        return out

    merged: dict = {}
    for layer in layers:
        merged = deep_merge(merged, resolve(layer))

    return {"config": merged, "missing_vars": sorted(missing)}
""",
                "javascript": r"""function mergeAndResolveConfig(layers, envVars) {
  const isPlainObj = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
  const deepClone = (v) => (v === undefined ? undefined : JSON.parse(JSON.stringify(v)));

  const missing = new Set();
  const varRe = /\$\{([A-Za-z0-9_]+)\}/g;

  const resolve = (val) => {
    if (isPlainObj(val)) {
      const res = {};
      for (const [k, v] of Object.entries(val)) {
        res[k] = resolve(v);
      }
      return res;
    }
    if (typeof val === "string") {
      return val.replace(varRe, (full, name) => {
        if (Object.prototype.hasOwnProperty.call(envVars, name)) {
          return String(envVars[name]);
        }
        missing.add(name);
        return full;
      });
    }
    return deepClone(val);
  };

  const deepMerge = (base, override) => {
    const out = deepClone(base);
    for (const [k, v] of Object.entries(override)) {
      if (isPlainObj(out[k]) && isPlainObj(v)) {
        out[k] = deepMerge(out[k], v);
      } else if (Array.isArray(out[k]) && Array.isArray(v)) {
        out[k] = [...deepClone(out[k]), ...deepClone(v)];
      } else {
        out[k] = deepClone(v);
      }
    }
    return out;
  };

  let merged = {};
  for (const layer of layers) {
    merged = deepMerge(merged, resolve(layer));
  }

  return { config: merged, missing_vars: [...missing].sort() };
}
""",
                "typescript": r"""function mergeAndResolveConfig(
  layers: Record<string, any>[],
  envVars: Record<string, string>
): { config: Record<string, any>; missing_vars: string[] } {
  const isPlainObj = (v: any): v is Record<string, any> =>
    v !== null && typeof v === "object" && !Array.isArray(v);
  const deepClone = (v: any): any => (v === undefined ? undefined : JSON.parse(JSON.stringify(v)));

  const missing = new Set<string>();
  const varRe = /\$\{([A-Za-z0-9_]+)\}/g;

  const resolve = (val: any): any => {
    if (isPlainObj(val)) {
      const res: Record<string, any> = {};
      for (const [k, v] of Object.entries(val)) {
        res[k] = resolve(v);
      }
      return res;
    }
    if (typeof val === "string") {
      return val.replace(varRe, (full: string, name: string) => {
        if (Object.prototype.hasOwnProperty.call(envVars, name)) {
          return String(envVars[name]);
        }
        missing.add(name);
        return full;
      });
    }
    return deepClone(val);
  };

  const deepMerge = (base: Record<string, any>, override: Record<string, any>): Record<string, any> => {
    const out = deepClone(base);
    for (const [k, v] of Object.entries(override)) {
      if (isPlainObj(out[k]) && isPlainObj(v)) {
        out[k] = deepMerge(out[k], v);
      } else if (Array.isArray(out[k]) && Array.isArray(v)) {
        out[k] = [...deepClone(out[k]), ...deepClone(v)];
      } else {
        out[k] = deepClone(v);
      }
    }
    return out;
  };

  let merged: Record<string, any> = {};
  for (const layer of layers) {
    merged = deepMerge(merged, resolve(layer));
  }

  return { config: merged, missing_vars: [...missing].sort() };
}
""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing config secret redactor is pre-loaded in the editor, but security audits caught leaked uppercase credentials, webhook secrets inside arrays, and nested secret blocks. "
                "Read the code, run Sample Tests, diagnose the redaction leaks aloud, and fix the implementation."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份配置敏感信息脱敏脚本，但安全审计发现大写键名凭证、数组中的 Webhook 密钥及嵌套密钥对象均发生泄漏。"
                "请阅读代码、运行示例测试，口头诊断脱敏漏洞并修复实现。"
            ),
            "debug_bugs_rubric": [
                "Checks sensitive keywords case-sensitively (missing .lower()), leaking keys like 'DB_PASSWORD' or 'clientSecret'.",
                "Recurses into nested dicts under a sensitive key (e.g. 'secrets') instead of replacing the entire value with '[REDACTED]'.",
                "Does not recurse into lists, leaking sensitive fields inside objects nested within arrays.",
            ],
            "debug_starter_code": {
                "python": r"""_SENSITIVE_KEYWORDS = ("password", "secret", "token", "api_key")


def redact_secrets(config: dict) -> dict:
    def is_sensitive(key: str) -> bool:
        return any(kw in key for kw in _SENSITIVE_KEYWORDS)

    def scrub(val):
        if isinstance(val, dict):
            out = {}
            for k, v in val.items():
                if isinstance(v, dict):
                    out[k] = scrub(v)
                elif is_sensitive(k):
                    out[k] = "[REDACTED]"
                else:
                    out[k] = v
            return out
        return val

    return scrub(config)
""",
                "javascript": r"""function redactSecrets(config) {
  const keywords = ["password", "secret", "token", "api_key"];
  const isSensitive = (key) => keywords.some((kw) => key.includes(kw));
  const isPlainObj = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
  const scrub = (val) => {
    if (isPlainObj(val)) {
      const out = {};
      for (const [k, v] of Object.entries(val)) {
        if (isPlainObj(v)) {
          out[k] = scrub(v);
        } else if (isSensitive(k)) {
          out[k] = "[REDACTED]";
        } else {
          out[k] = v;
        }
      }
      return out;
    }
    return val;
  };
  return scrub(config);
}
""",
                "typescript": r"""function redactSecrets(config: Record<string, any>): Record<string, any> {
  const keywords = ["password", "secret", "token", "api_key"];
  const isSensitive = (key: string): boolean => keywords.some((kw) => key.includes(kw));
  const isPlainObj = (v: any): v is Record<string, any> =>
    v !== null && typeof v === "object" && !Array.isArray(v);
  const scrub = (val: any): any => {
    if (isPlainObj(val)) {
      const out: Record<string, any> = {};
      for (const [k, v] of Object.entries(val)) {
        if (isPlainObj(v)) {
          out[k] = scrub(v);
        } else if (isSensitive(k)) {
          out[k] = "[REDACTED]";
        } else {
          out[k] = v;
        }
      }
      return out;
    }
    return val;
  };
  return scrub(config);
}
""",
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing config-diff audit script is pre-loaded in the editor, but it silently hides secret rotations and leaks secrets inside newly added config blocks. "
                "Read the code, run Sample Tests, diagnose the redaction-order bugs aloud, and fix the auditor."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份配置变更审计脚本，但它会漏报密钥轮换事件，并在新增配置块中明文暴露嵌套密钥。"
                "请阅读代码、运行示例测试，口头分析比较与脱敏时机缺陷并修复实现。"
            ),
            "debug_bugs_rubric": [
                "Redacts sensitive leaf values before running deep_equal, turning old and new rotated secrets into identical '[REDACTED]' strings so rotations are dropped from the diff.",
                "Emits raw unredacted objects for added/removed non-sensitive keys without calling redact_val(), leaking nested secret fields inside newly added blocks.",
                "Fails to propagate inherited_sens down recursive walk calls when descending into a sensitive container key.",
            ],
            "debug_starter_code": {
                "python": r"""_SENSITIVE_KW = ("password", "secret", "token", "api_key")


def audit_config_diff(old_config: dict, new_config: dict) -> list[dict]:
    def is_sensitive(key: str) -> bool:
        low = key.lower()
        return any(kw in low for kw in _SENSITIVE_KW)

    def redact_val(val):
        if isinstance(val, dict):
            return {k: ("[REDACTED]" if is_sensitive(k) else redact_val(v)) for k, v in val.items()}
        if isinstance(val, list):
            return [redact_val(x) for x in val]
        return val

    def deep_equal(a, b) -> bool:
        if type(a) is not type(b):
            return False
        if isinstance(a, dict):
            if a.keys() != b.keys():
                return False
            return all(deep_equal(a[k], b[k]) for k in a)
        if isinstance(a, list):
            if len(a) != len(b):
                return False
            return all(deep_equal(x, y) for x, y in zip(a, b))
        return a == b

    changes: list[dict] = []

    def walk(old_obj: dict, new_obj: dict, prefix: str, inherited_sens: bool) -> None:
        for k in sorted(set(old_obj.keys()) | set(new_obj.keys())):
            path = f"{prefix}.{k}" if prefix else k
            sens = inherited_sens or is_sensitive(k)
            in_old = k in old_obj
            in_new = k in new_obj
            if not in_old:
                nv = "[REDACTED]" if sens else new_obj[k]
                changes.append({"path": path, "type": "added", "old": None, "new": nv})
            elif not in_new:
                ov = "[REDACTED]" if sens else old_obj[k]
                changes.append({"path": path, "type": "removed", "old": ov, "new": None})
            elif isinstance(old_obj[k], dict) and isinstance(new_obj[k], dict):
                walk(old_obj[k], new_obj[k], path, False)
            else:
                ov = "[REDACTED]" if sens else redact_val(old_obj[k])
                nv = "[REDACTED]" if sens else redact_val(new_obj[k])
                if not deep_equal(ov, nv):
                    changes.append({"path": path, "type": "changed", "old": ov, "new": nv})

    walk(old_config, new_config, "", False)
    changes.sort(key=lambda item: item["path"])
    return changes
""",
                "javascript": r"""function auditConfigDiff(oldConfig, newConfig) {
  const keywords = ["password", "secret", "token", "api_key"];
  const isPlainObj = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
  const isSensitive = (k) => {
    const low = k.toLowerCase();
    return keywords.some((kw) => low.includes(kw));
  };
  const redactVal = (val) => {
    if (Array.isArray(val)) return val.map(redactVal);
    if (isPlainObj(val)) {
      const out = {};
      for (const [k, v] of Object.entries(val)) {
        out[k] = isSensitive(k) ? "[REDACTED]" : redactVal(v);
      }
      return out;
    }
    return val;
  };
  const deepEqual = (a, b) => {
    if (a === b) return true;
    if (typeof a !== typeof b || a === null || b === null) return false;
    if (Array.isArray(a) !== Array.isArray(b)) return false;
    if (Array.isArray(a)) {
      return a.length === b.length && a.every((v, i) => deepEqual(v, b[i]));
    }
    if (isPlainObj(a) && isPlainObj(b)) {
      const ka = Object.keys(a);
      const kb = Object.keys(b);
      return ka.length === kb.length && ka.every((k) => Object.prototype.hasOwnProperty.call(b, k) && deepEqual(a[k], b[k]));
    }
    return false;
  };

  const changes = [];
  const walk = (oldObj, newObj, prefix, inheritedSens) => {
    const keys = [...new Set([...Object.keys(oldObj), ...Object.keys(newObj)])].sort();
    for (const k of keys) {
      const path = prefix ? `${prefix}.${k}` : k;
      const sens = inheritedSens || isSensitive(k);
      const inOld = Object.prototype.hasOwnProperty.call(oldObj, k);
      const inNew = Object.prototype.hasOwnProperty.call(newObj, k);
      if (!inOld) {
        changes.push({ path, type: "added", old: null, new: sens ? "[REDACTED]" : newObj[k] });
      } else if (!inNew) {
        changes.push({ path, type: "removed", old: sens ? "[REDACTED]" : oldObj[k], new: null });
      } else if (isPlainObj(oldObj[k]) && isPlainObj(newObj[k])) {
        walk(oldObj[k], newObj[k], path, false);
      } else {
        const ov = sens ? "[REDACTED]" : redactVal(oldObj[k]);
        const nv = sens ? "[REDACTED]" : redactVal(newObj[k]);
        if (!deepEqual(ov, nv)) {
          changes.push({ path, type: "changed", old: ov, new: nv });
        }
      }
    }
  };

  walk(oldConfig, newConfig, "", false);
  changes.sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));
  return changes;
}
""",
                "typescript": r"""function auditConfigDiff(
  oldConfig: Record<string, any>,
  newConfig: Record<string, any>
): Array<{ path: string; type: string; old: any; new: any }> {
  const keywords = ["password", "secret", "token", "api_key"];
  const isPlainObj = (v: any): v is Record<string, any> =>
    v !== null && typeof v === "object" && !Array.isArray(v);
  const isSensitive = (k: string): boolean => {
    const low = k.toLowerCase();
    return keywords.some((kw) => low.includes(kw));
  };
  const redactVal = (val: any): any => {
    if (Array.isArray(val)) return val.map(redactVal);
    if (isPlainObj(val)) {
      const out: Record<string, any> = {};
      for (const [k, v] of Object.entries(val)) {
        out[k] = isSensitive(k) ? "[REDACTED]" : redactVal(v);
      }
      return out;
    }
    return val;
  };
  const deepEqual = (a: any, b: any): boolean => {
    if (a === b) return true;
    if (typeof a !== typeof b || a === null || b === null) return false;
    if (Array.isArray(a) !== Array.isArray(b)) return false;
    if (Array.isArray(a)) {
      return a.length === b.length && a.every((v, i) => deepEqual(v, b[i]));
    }
    if (isPlainObj(a) && isPlainObj(b)) {
      const ka = Object.keys(a);
      const kb = Object.keys(b);
      return (
        ka.length === kb.length &&
        ka.every((k) => Object.prototype.hasOwnProperty.call(b, k) && deepEqual(a[k], b[k]))
      );
    }
    return false;
  };

  const changes: Array<{ path: string; type: string; old: any; new: any }> = [];
  const walk = (
    oldObj: Record<string, any>,
    newObj: Record<string, any>,
    prefix: string,
    inheritedSens: boolean
  ): void => {
    const keys = [...new Set([...Object.keys(oldObj), ...Object.keys(newObj)])].sort();
    for (const k of keys) {
      const path = prefix ? `${prefix}.${k}` : k;
      const sens = inheritedSens || isSensitive(k);
      const inOld = Object.prototype.hasOwnProperty.call(oldObj, k);
      const inNew = Object.prototype.hasOwnProperty.call(newObj, k);
      if (!inOld) {
        changes.push({ path, type: "added", old: null, new: sens ? "[REDACTED]" : newObj[k] });
      } else if (!inNew) {
        changes.push({ path, type: "removed", old: sens ? "[REDACTED]" : oldObj[k], new: null });
      } else if (isPlainObj(oldObj[k]) && isPlainObj(newObj[k])) {
        walk(oldObj[k], newObj[k], path, false);
      } else {
        const ov = sens ? "[REDACTED]" : redactVal(oldObj[k]);
        const nv = sens ? "[REDACTED]" : redactVal(newObj[k]);
        if (!deepEqual(ov, nv)) {
          changes.push({ path, type: "changed", old: ov, new: nv });
        }
      }
    }
  };

  walk(oldConfig, newConfig, "", false);
  changes.sort((a, b) => (a.path < b.path ? -1 : a.path > b.path ? 1 : 0));
  return changes;
}
""",
            },
        },
    },

    # =========================================================================
    # 8. devops-ci-dag-runner-mid
    # =========================================================================
    "devops-ci-dag-runner-mid": {
        1: {
            "debug_task_note_en": (
                "An existing CI pipeline stage-grouping script is pre-loaded in the editor, but it returns partial stages instead of rejecting cyclic graphs and miscounts duplicate dependencies. "
                "Read the code, run Sample Tests, diagnose the topological-sort bugs aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份 CI 流水线阶段分组脚本，但在存在局部循环依赖时它未能返回空数组，且会重复计数重复声明的依赖。"
                "请阅读代码、运行示例测试，口头诊断拓扑排序缺陷并修复代码。"
            ),
            "debug_bugs_rubric": [
                "Returns partial waves without verifying visited == len(jobs), failing to return [] when a partial cycle exists elsewhere in the pipeline.",
                "Does not deduplicate each job's deps list before counting in-degrees, causing duplicate dependency entries to deadlock downstream jobs.",
                "Omits alphabetical sorting within each pipeline stage.",
            ],
            "debug_starter_code": {
                "python": r"""def group_pipeline_stages(jobs: list[dict]) -> list[list[str]]:
    if not jobs:
        return []
    indeg: dict[str, int] = {}
    adj: dict[str, list[str]] = {}
    for j in jobs:
        jid = j["id"]
        deps = j.get("deps", [])
        indeg[jid] = len(deps)
        adj.setdefault(jid, [])
        for dep in deps:
            adj.setdefault(dep, []).append(jid)

    waves: list[list[str]] = []
    ready = [jid for jid, d in indeg.items() if d == 0]
    while ready:
        waves.append(ready)
        nxt: list[str] = []
        for u in ready:
            for v in adj.get(u, []):
                indeg[v] -= 1
                if indeg[v] == 0:
                    nxt.append(v)
        ready = nxt

    return waves
""",
                "javascript": r"""function groupPipelineStages(jobs) {
  if (!jobs.length) return [];
  const indeg = new Map();
  const adj = new Map();
  for (const j of jobs) {
    const deps = j.deps || [];
    indeg.set(j.id, deps.length);
    if (!adj.has(j.id)) adj.set(j.id, []);
    for (const dep of deps) {
      if (!adj.has(dep)) adj.set(dep, []);
      adj.get(dep).push(j.id);
    }
  }
  const waves = [];
  let ready = [...indeg.entries()].filter(([, d]) => d === 0).map(([id]) => id);
  while (ready.length) {
    waves.push(ready);
    const nxt = [];
    for (const u of ready) {
      for (const v of adj.get(u) || []) {
        indeg.set(v, indeg.get(v) - 1);
        if (indeg.get(v) === 0) nxt.push(v);
      }
    }
    ready = nxt;
  }
  return waves;
}
""",
                "typescript": r"""function groupPipelineStages(jobs: Array<{ id: string; deps: string[] }>): string[][] {
  if (!jobs.length) return [];
  const indeg = new Map<string, number>();
  const adj = new Map<string, string[]>();
  for (const j of jobs) {
    const deps = j.deps || [];
    indeg.set(j.id, deps.length);
    if (!adj.has(j.id)) adj.set(j.id, []);
    for (const dep of deps) {
      if (!adj.has(dep)) adj.set(dep, []);
      adj.get(dep)!.push(j.id);
    }
  }
  const waves: string[][] = [];
  let ready = [...indeg.entries()].filter(([, d]) => d === 0).map(([id]) => id);
  while (ready.length) {
    waves.push(ready);
    const nxt: string[] = [];
    for (const u of ready) {
      for (const v of adj.get(u) || []) {
        const nextDeg = indeg.get(v)! - 1;
        indeg.set(v, nextDeg);
        if (nextDeg === 0) nxt.push(v);
      }
    }
    ready = nxt;
  }
  return waves;
}
""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing CI critical-path analyzer is pre-loaded in the editor, but it breaks equal-duration ties inconsistently and fails to reject cyclic pipelines. "
                "Read the code, run Sample Tests, diagnose the DP tie-breaking and cycle bugs aloud, and fix the analyzer."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份 CI 关键路径分析脚本，但它在等长路径平局时的择优规则有误，且未拦截含环流水线。"
                "请阅读代码、运行示例测试，口头分析动态规划平局比较与环检测缺陷并修复代码。"
            ),
            "debug_bugs_rubric": [
                "Breaks equal-duration predecessor ties by comparing only the immediate predecessor ID (p < best_p_id) instead of comparing the full predecessor path lexicographically.",
                "Omits the cycle check (len(topo) != len(jobs)), returning a partial critical path rather than {total_duration: 0, path: []} when a cycle is present.",
            ],
            "debug_starter_code": {
                "python": r"""from collections import deque


def find_critical_path(jobs: list[dict]) -> dict:
    if not jobs:
        return {"total_duration": 0, "path": []}

    dur: dict[str, int] = {}
    deps_map: dict[str, list[str]] = {}
    indeg: dict[str, int] = {}
    adj: dict[str, list[str]] = {}

    for j in jobs:
        jid = j["id"]
        dur[jid] = j["duration"]
        ud = list(set(j.get("deps", [])))
        deps_map[jid] = ud
        indeg[jid] = len(ud)
        adj.setdefault(jid, [])
        for d in ud:
            adj.setdefault(d, []).append(jid)

    q = deque(jid for jid, deg in indeg.items() if deg == 0)
    topo: list[str] = []
    while q:
        u = q.popleft()
        topo.append(u)
        for v in adj.get(u, []):
            indeg[v] -= 1
            if indeg[v] == 0:
                q.append(v)

    if not topo:
        return {"total_duration": 0, "path": []}

    best_dur: dict[str, int] = {}
    best_path: dict[str, list[str]] = {}

    for u in topo:
        if not deps_map[u]:
            best_dur[u] = dur[u]
            best_path[u] = [u]
        else:
            best_p_dur = -1
            best_p_id = ""
            best_p_path: list[str] = []
            for p in deps_map[u]:
                cand_d = best_dur[p]
                if cand_d > best_p_dur or (cand_d == best_p_dur and p < best_p_id):
                    best_p_dur = cand_d
                    best_p_id = p
                    best_p_path = best_path[p]
            best_dur[u] = best_p_dur + dur[u]
            best_path[u] = best_p_path + [u]

    ans_dur = -1
    ans_path: list[str] = []
    for u in topo:
        if best_dur[u] > ans_dur or (best_dur[u] == ans_dur and best_path[u] < ans_path):
            ans_dur = best_dur[u]
            ans_path = best_path[u]

    return {"total_duration": ans_dur, "path": ans_path}
""",
                "javascript": r"""function findCriticalPath(jobs) {
  if (!jobs.length) return { total_duration: 0, path: [] };
  const dur = new Map();
  const depsMap = new Map();
  const indeg = new Map();
  const adj = new Map();

  for (const j of jobs) {
    dur.set(j.id, j.duration);
    const ud = [...new Set(j.deps || [])];
    depsMap.set(j.id, ud);
    indeg.set(j.id, ud.length);
    if (!adj.has(j.id)) adj.set(j.id, []);
    for (const d of ud) {
      if (!adj.has(d)) adj.set(d, []);
      adj.get(d).push(j.id);
    }
  }

  const queue = [];
  for (const [id, deg] of indeg.entries()) {
    if (deg === 0) queue.push(id);
  }
  const topo = [];
  for (let head = 0; head < queue.length; head++) {
    const u = queue[head];
    topo.push(u);
    for (const v of adj.get(u) || []) {
      const nd = indeg.get(v) - 1;
      indeg.set(v, nd);
      if (nd === 0) queue.push(v);
    }
  }
  if (!topo.length) return { total_duration: 0, path: [] };

  const lexLess = (a, b) => {
    const n = Math.min(a.length, b.length);
    for (let i = 0; i < n; i++) {
      if (a[i] !== b[i]) return a[i] < b[i];
    }
    return a.length < b.length;
  };

  const bestDur = new Map();
  const bestPath = new Map();
  for (const u of topo) {
    const deps = depsMap.get(u);
    if (!deps.length) {
      bestDur.set(u, dur.get(u));
      bestPath.set(u, [u]);
    } else {
      let bd = -1;
      let bestPid = "";
      let bp = [];
      for (const p of deps) {
        const cd = bestDur.get(p);
        if (cd > bd || (cd === bd && p < bestPid)) {
          bd = cd;
          bestPid = p;
          bp = bestPath.get(p);
        }
      }
      bestDur.set(u, bd + dur.get(u));
      bestPath.set(u, [...bp, u]);
    }
  }

  let ansDur = -1;
  let ansPath = [];
  for (const u of topo) {
    const cd = bestDur.get(u);
    const cp = bestPath.get(u);
    if (cd > ansDur || (cd === ansDur && lexLess(cp, ansPath))) {
      ansDur = cd;
      ansPath = cp;
    }
  }
  return { total_duration: ansDur, path: ansPath };
}
""",
                "typescript": r"""function findCriticalPath(
  jobs: Array<{ id: string; duration: number; deps: string[] }>
): { total_duration: number; path: string[] } {
  if (!jobs.length) return { total_duration: 0, path: [] };
  const dur = new Map<string, number>();
  const depsMap = new Map<string, string[]>();
  const indeg = new Map<string, number>();
  const adj = new Map<string, string[]>();

  for (const j of jobs) {
    dur.set(j.id, j.duration);
    const ud = [...new Set(j.deps || [])];
    depsMap.set(j.id, ud);
    indeg.set(j.id, ud.length);
    if (!adj.has(j.id)) adj.set(j.id, []);
    for (const d of ud) {
      if (!adj.has(d)) adj.set(d, []);
      adj.get(d)!.push(j.id);
    }
  }

  const queue: string[] = [];
  for (const [id, deg] of indeg.entries()) {
    if (deg === 0) queue.push(id);
  }
  const topo: string[] = [];
  for (let head = 0; head < queue.length; head++) {
    const u = queue[head];
    topo.push(u);
    for (const v of adj.get(u) || []) {
      const nd = indeg.get(v)! - 1;
      indeg.set(v, nd);
      if (nd === 0) queue.push(v);
    }
  }
  if (!topo.length) return { total_duration: 0, path: [] };

  const lexLess = (a: string[], b: string[]): boolean => {
    const n = Math.min(a.length, b.length);
    for (let i = 0; i < n; i++) {
      if (a[i] !== b[i]) return a[i] < b[i];
    }
    return a.length < b.length;
  };

  const bestDur = new Map<string, number>();
  const bestPath = new Map<string, string[]>();
  for (const u of topo) {
    const deps = depsMap.get(u)!;
    if (!deps.length) {
      bestDur.set(u, dur.get(u)!);
      bestPath.set(u, [u]);
    } else {
      let bd = -1;
      let bestPid = "";
      let bp: string[] = [];
      for (const p of deps) {
        const cd = bestDur.get(p)!;
        if (cd > bd || (cd === bd && p < bestPid)) {
          bd = cd;
          bestPid = p;
          bp = bestPath.get(p)!;
        }
      }
      bestDur.set(u, bd + dur.get(u)!);
      bestPath.set(u, [...bp, u]);
    }
  }

  let ansDur = -1;
  let ansPath: string[] = [];
  for (const u of topo) {
    const cd = bestDur.get(u)!;
    const cp = bestPath.get(u)!;
    if (cd > ansDur || (cd === ansDur && lexLess(cp, ansPath))) {
      ansDur = cd;
      ansPath = cp;
    }
  }
  return { total_duration: ansDur, path: ansPath };
}
""",
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing multi-worker CI runner simulator is pre-loaded in the editor, but cache-hit jobs distort LPT scheduling order and produce inaccurate total makespans. "
                "Read the code, run Sample Tests, diagnose the scheduling bugs aloud, and fix the simulator."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份多 Worker CI 执行器模拟脚本，但命中缓存的任务会干扰最长任务优先调度顺序，导致计算出的总耗时不准确。"
                "请阅读代码、运行示例测试，口头诊断优先级与并发完成处理缺陷并修复代码。"
            ),
            "debug_bugs_rubric": [
                "Orders the LPT ready queue using raw job duration instead of effective post-cache-hit duration, dispatching cached jobs ahead of genuinely slower uncached jobs.",
                "Pops only a single completed job per event tick instead of draining all jobs finishing simultaneously at timestamp now before re-dispatching.",
            ],
            "debug_starter_code": {
                "python": r"""import heapq


def simulate_runner_makespan(jobs: list[dict], max_workers: int, cache_hits: list[str]) -> int:
    if not jobs:
        return 0
    if max_workers <= 0:
        return -1

    hits = set(cache_hits)
    raw_dur: dict[str, int] = {}
    eff: dict[str, int] = {}
    indeg: dict[str, int] = {}
    adj: dict[str, list[str]] = {}

    for j in jobs:
        jid = j["id"]
        raw_dur[jid] = j["duration"]
        eff[jid] = j["cached_duration"] if jid in hits else j["duration"]
        ud = set(j.get("deps", []))
        indeg[jid] = len(ud)
        adj.setdefault(jid, [])
        for d in ud:
            adj.setdefault(d, []).append(jid)

    ready_heap: list[tuple[int, str]] = []
    for jid, deg in indeg.items():
        if deg == 0:
            heapq.heappush(ready_heap, (-raw_dur[jid], jid))

    running_heap: list[tuple[int, str]] = []
    now = 0
    completed = 0

    while ready_heap or running_heap:
        while ready_heap and len(running_heap) < max_workers:
            _, jid = heapq.heappop(ready_heap)
            heapq.heappush(running_heap, (now + eff[jid], jid))

        if not running_heap:
            break

        now, finished = heapq.heappop(running_heap)
        completed += 1
        for nxt in adj.get(finished, []):
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                heapq.heappush(ready_heap, (-raw_dur[nxt], nxt))

    return now if completed == len(jobs) else -1
""",
                "javascript": r"""function simulateRunnerMakespan(jobs, maxWorkers, cacheHits) {
  if (!jobs.length) return 0;
  if (maxWorkers <= 0) return -1;

  const hits = new Set(cacheHits);
  const rawDur = new Map();
  const eff = new Map();
  const indeg = new Map();
  const adj = new Map();

  for (const j of jobs) {
    rawDur.set(j.id, j.duration);
    eff.set(j.id, hits.has(j.id) ? j.cached_duration : j.duration);
    const ud = [...new Set(j.deps || [])];
    indeg.set(j.id, ud.length);
    if (!adj.has(j.id)) adj.set(j.id, []);
    for (const d of ud) {
      if (!adj.has(d)) adj.set(d, []);
      adj.get(d).push(j.id);
    }
  }

  const ready = [];
  for (const [id, deg] of indeg.entries()) {
    if (deg === 0) ready.push(id);
  }
  const sortReady = () => {
    ready.sort((a, b) => {
      const diff = rawDur.get(b) - rawDur.get(a);
      if (diff !== 0) return diff;
      return a < b ? -1 : a > b ? 1 : 0;
    });
  };

  let running = [];
  let now = 0;
  let completed = 0;

  while (ready.length || running.length) {
    sortReady();
    while (ready.length && running.length < maxWorkers) {
      const jid = ready.shift();
      running.push({ end: now + eff.get(jid), id: jid });
    }
    if (!running.length) break;
    running.sort((a, b) => (a.end !== b.end ? a.end - b.end : a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
    const finished = running.shift();
    now = finished.end;
    completed += 1;
    for (const nxt of adj.get(finished.id) || []) {
      const nd = indeg.get(nxt) - 1;
      indeg.set(nxt, nd);
      if (nd === 0) ready.push(nxt);
    }
  }

  return completed === jobs.length ? now : -1;
}
""",
                "typescript": r"""function simulateRunnerMakespan(
  jobs: Array<{ id: string; duration: number; cached_duration: number; deps: string[] }>,
  maxWorkers: number,
  cacheHits: string[]
): number {
  if (!jobs.length) return 0;
  if (maxWorkers <= 0) return -1;

  const hits = new Set<string>(cacheHits);
  const rawDur = new Map<string, number>();
  const eff = new Map<string, number>();
  const indeg = new Map<string, number>();
  const adj = new Map<string, string[]>();

  for (const j of jobs) {
    rawDur.set(j.id, j.duration);
    eff.set(j.id, hits.has(j.id) ? j.cached_duration : j.duration);
    const ud = [...new Set(j.deps || [])];
    indeg.set(j.id, ud.length);
    if (!adj.has(j.id)) adj.set(j.id, []);
    for (const d of ud) {
      if (!adj.has(d)) adj.set(d, []);
      adj.get(d)!.push(j.id);
    }
  }

  const ready: string[] = [];
  for (const [id, deg] of indeg.entries()) {
    if (deg === 0) ready.push(id);
  }
  const sortReady = (): void => {
    ready.sort((a, b) => {
      const diff = rawDur.get(b)! - rawDur.get(a)!;
      if (diff !== 0) return diff;
      return a < b ? -1 : a > b ? 1 : 0;
    });
  };

  let running: Array<{ end: number; id: string }> = [];
  let now = 0;
  let completed = 0;

  while (ready.length || running.length) {
    sortReady();
    while (ready.length && running.length < maxWorkers) {
      const jid = ready.shift()!;
      running.push({ end: now + eff.get(jid)!, id: jid });
    }
    if (!running.length) break;
    running.sort((a, b) => (a.end !== b.end ? a.end - b.end : a.id < b.id ? -1 : a.id > b.id ? 1 : 0));
    const finished = running.shift()!;
    now = finished.end;
    completed += 1;
    for (const nxt of adj.get(finished.id) || []) {
      const nd = indeg.get(nxt)! - 1;
      indeg.set(nxt, nd);
      if (nd === 0) ready.push(nxt);
    }
  }

  return completed === jobs.length ? now : -1;
}
""",
            },
        },
    },

    # =========================================================================
    # 9. devops-log-quota-mid
    # =========================================================================
    "devops-log-quota-mid": {
        1: {
            "debug_task_note_en": (
                "An existing log-ingestion sampler is pre-loaded in the editor, but ERROR and FATAL spikes are skewing INFO/DEBUG sampling cadences and risking dropped FATAL events. "
                "Read the code, run Sample Tests, diagnose the sampling counter bugs aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份日志采集抽样脚本，但 ERROR/FATAL 日志会干扰 INFO/DEBUG 的抽样计数节奏，且 FATAL 日志存在被误抽样丢弃的风险。"
                "请阅读代码、运行示例测试，口头诊断计数器与级别判断缺陷并修复代码。"
            ),
            "debug_bugs_rubric": [
                "Increments the per-service sampling counter for ERROR and FATAL logs as well, shifting the modulo alignment of subsequent INFO/DEBUG logs.",
                "Always retains only 'ERROR' logs and forgets to unconditionally retain 'FATAL' logs.",
            ],
            "debug_starter_code": {
                "python": r"""def sample_logs(logs: list[dict], sample_every: int) -> list[str]:
    counts: dict[str, int] = {}
    kept: list[str] = []
    for log in logs:
        svc = log["service"]
        counts[svc] = counts.get(svc, 0) + 1
        if log["level"] == "ERROR":
            kept.append(log["id"])
        elif sample_every > 0 and counts[svc] % sample_every == 0:
            kept.append(log["id"])
    return kept
""",
                "javascript": r"""function sampleLogs(logs, sampleEvery) {
  const counts = new Map();
  const kept = [];
  for (const log of logs) {
    const next = (counts.get(log.service) || 0) + 1;
    counts.set(log.service, next);
    if (log.level === "ERROR") {
      kept.push(log.id);
    } else if (sampleEvery > 0 && next % sampleEvery === 0) {
      kept.push(log.id);
    }
  }
  return kept;
}
""",
                "typescript": r"""function sampleLogs(
  logs: Array<{ id: string; service: string; level: string }>,
  sampleEvery: number
): string[] {
  const counts = new Map<string, number>();
  const kept: string[] = [];
  for (const log of logs) {
    const next = (counts.get(log.service) || 0) + 1;
    counts.set(log.service, next);
    if (log.level === "ERROR") {
      kept.push(log.id);
    } else if (sampleEvery > 0 && next % sampleEvery === 0) {
      kept.push(log.id);
    }
  }
  return kept;
}
""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing error-burst detector is pre-loaded in the editor, but it triggers false alarms on chatty INFO traffic while missing exact-boundary and simultaneous error storms. "
                "Read the code, run Sample Tests, diagnose the filtering and window bugs aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份错误突发检测脚本，但它会把高频 INFO 日志误判为错误突发，同时漏检刚好踩在窗口边界或同一秒爆发的错误。"
                "请阅读代码、运行示例测试，口头分析过滤与窗口边界缺陷并完成修复。"
            ),
            "debug_bugs_rubric": [
                "Includes all log levels (including INFO/DEBUG) instead of filtering strictly to ERROR and FATAL logs.",
                "Shrinks the sliding window using >= window_sec instead of > window_sec, treating the interval as exclusive and missing exact-boundary and zero-width simultaneous bursts.",
                "Omits alphabetical sorting on the returned list of flagged service names.",
            ],
            "debug_starter_code": {
                "python": r"""def detect_error_bursts(logs: list[dict], window_sec: int, threshold: int) -> list[str]:
    if threshold <= 0 or not logs:
        return []
    by_service: dict[str, list[int]] = {}
    for log in logs:
        by_service.setdefault(log["service"], []).append(log["timestamp"])

    flagged: list[str] = []
    for svc, times in by_service.items():
        times.sort()
        left = 0
        for right, t in enumerate(times):
            while left < right and t - times[left] >= window_sec:
                left += 1
            if right - left + 1 >= threshold:
                flagged.append(svc)
                break
    return flagged
""",
                "javascript": r"""function detectErrorBursts(logs, windowSec, threshold) {
  if (threshold <= 0 || !logs.length) return [];
  const byService = new Map();
  for (const log of logs) {
    if (!byService.has(log.service)) byService.set(log.service, []);
    byService.get(log.service).push(log.timestamp);
  }
  const flagged = [];
  for (const [svc, times] of byService.entries()) {
    times.sort((a, b) => a - b);
    let left = 0;
    for (let right = 0; right < times.length; right++) {
      while (left < right && times[right] - times[left] >= windowSec) {
        left += 1;
      }
      if (right - left + 1 >= threshold) {
        flagged.push(svc);
        break;
      }
    }
  }
  return flagged;
}
""",
                "typescript": r"""function detectErrorBursts(
  logs: Array<{ service: string; level: string; timestamp: number }>,
  windowSec: number,
  threshold: number
): string[] {
  if (threshold <= 0 || !logs.length) return [];
  const byService = new Map<string, number[]>();
  for (const log of logs) {
    if (!byService.has(log.service)) byService.set(log.service, []);
    byService.get(log.service)!.push(log.timestamp);
  }
  const flagged: string[] = [];
  for (const [svc, times] of byService.entries()) {
    times.sort((a, b) => a - b);
    let left = 0;
    for (let right = 0; right < times.length; right++) {
      while (left < right && times[right] - times[left] >= windowSec) {
        left += 1;
      }
      if (right - left + 1 >= threshold) {
        flagged.push(svc);
        break;
      }
    }
  }
  return flagged;
}
""",
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing multi-tenant log-quota enforcer is pre-loaded in the editor, but it drops small logs that still fit in remaining budget and scrambles chronological ordering. "
                "Read the code, run Sample Tests, diagnose the quota-packing and ordering bugs aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份多租户日志字节配额控制脚本，但它在遇到单条超限日志时会提前终止扫描，且输出未恢复原始时间顺序。"
                "请阅读代码、运行示例测试，口头分析配额截断与输出排序缺陷并修复实现。"
            ),
            "debug_bugs_rubric": [
                "Breaks out of a tenant's priority loop on the first oversized log instead of continuing to check smaller remaining logs that still fit within quota.",
                "Emits kept log IDs grouped by tenant in priority order rather than restoring the original chronological input order.",
            ],
            "debug_starter_code": {
                "python": r"""def enforce_tenant_quota(logs: list[dict], tenant_quotas: dict[str, int]) -> list[str]:
    prio = {"FATAL": 4, "ERROR": 3, "INFO": 2, "DEBUG": 1}
    by_tenant: dict[str, list[tuple[int, int, int, str]]] = {}
    for idx, log in enumerate(logs):
        by_tenant.setdefault(log["tenant"], []).append(
            (-prio.get(log["level"], 0), idx, log["bytes"], log["id"])
        )

    kept_ids: list[str] = []
    for tenant, items in by_tenant.items():
        quota = tenant_quotas.get(tenant, 0)
        items.sort()
        used = 0
        for _, _, size, lid in items:
            if used + size <= quota:
                used += size
                kept_ids.append(lid)
            else:
                break

    return kept_ids
""",
                "javascript": r"""function enforceTenantQuota(logs, tenantQuotas) {
  const prio = { FATAL: 4, ERROR: 3, INFO: 2, DEBUG: 1 };
  const byTenant = new Map();
  logs.forEach((log, idx) => {
    if (!byTenant.has(log.tenant)) byTenant.set(log.tenant, []);
    byTenant.get(log.tenant).push({
      p: prio[log.level] || 0,
      idx,
      bytes: log.bytes,
      id: log.id,
    });
  });

  const keptIds = [];
  for (const [tenant, items] of byTenant.entries()) {
    const quota = Object.prototype.hasOwnProperty.call(tenantQuotas, tenant) ? tenantQuotas[tenant] : 0;
    items.sort((a, b) => (b.p !== a.p ? b.p - a.p : a.idx - b.idx));
    let used = 0;
    for (const item of items) {
      if (used + item.bytes <= quota) {
        used += item.bytes;
        keptIds.push(item.id);
      } else {
        break;
      }
    }
  }

  return keptIds;
}
""",
                "typescript": r"""function enforceTenantQuota(
  logs: Array<{ id: string; tenant: string; level: string; bytes: number }>,
  tenantQuotas: Record<string, number>
): string[] {
  const prio: Record<string, number> = { FATAL: 4, ERROR: 3, INFO: 2, DEBUG: 1 };
  const byTenant = new Map<string, Array<{ p: number; idx: number; bytes: number; id: string }>>();
  logs.forEach((log, idx) => {
    if (!byTenant.has(log.tenant)) byTenant.set(log.tenant, []);
    byTenant.get(log.tenant)!.push({
      p: prio[log.level] || 0,
      idx,
      bytes: log.bytes,
      id: log.id,
    });
  });

  const keptIds: string[] = [];
  for (const [tenant, items] of byTenant.entries()) {
    const quota = Object.prototype.hasOwnProperty.call(tenantQuotas, tenant) ? tenantQuotas[tenant] : 0;
    items.sort((a, b) => (b.p !== a.p ? b.p - a.p : a.idx - b.idx));
    let used = 0;
    for (const item of items) {
      if (used + item.bytes <= quota) {
        used += item.bytes;
        keptIds.push(item.id);
      } else {
        break;
      }
    }
  }

  return keptIds;
}
""",
            },
        },
    },

    # =========================================================================
    # 10. devops-lb-health-mid
    # =========================================================================
    "devops-lb-health-mid": {
        1: {
            "debug_task_note_en": (
                "An existing load-balancer health-check state machine is pre-loaded in the editor, but flapping backends get evicted on non-consecutive failures and unknown targets pollute the pool map. "
                "Read the code, run Sample Tests, diagnose the hysteresis bugs aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份负载均衡健康检查状态机脚本，但抖动节点会在非连续失败时被误摘除，且未知后端节点也会混入状态结果。"
                "请阅读代码、运行示例测试，口头诊断连续计数与节点过滤缺陷并完成修复。"
            ),
            "debug_bugs_rubric": [
                "Fails to reset the opposite streak counter (fails=0 on pass, passes=0 on fail), triggering transitions on cumulative rather than consecutive probes.",
                "Adds unknown probe backend IDs into the state map instead of ignoring probes for backends not registered in the input list.",
            ],
            "debug_starter_code": {
                "python": r"""def evaluate_backend_health(
    backends: list[str],
    probes: list[list],
    unhealthy_threshold: int,
    healthy_threshold: int,
) -> dict[str, str]:
    state = {b: "healthy" for b in backends}
    fails = {b: 0 for b in backends}
    passes = {b: 0 for b in backends}

    for bid, ok in probes:
        if bid not in state:
            state[bid] = "healthy"
            fails[bid] = 0
            passes[bid] = 0
        if ok:
            passes[bid] += 1
            if state[bid] == "unhealthy" and passes[bid] >= healthy_threshold:
                state[bid] = "healthy"
        else:
            fails[bid] += 1
            if state[bid] == "healthy" and fails[bid] >= unhealthy_threshold:
                state[bid] = "unhealthy"

    return state
""",
                "javascript": r"""function evaluateBackendHealth(backends, probes, unhealthyThreshold, healthyThreshold) {
  const state = {};
  const fails = {};
  const passes = {};
  for (const b of backends) {
    state[b] = "healthy";
    fails[b] = 0;
    passes[b] = 0;
  }
  for (const [bid, ok] of probes) {
    if (!Object.prototype.hasOwnProperty.call(state, bid)) {
      state[bid] = "healthy";
      fails[bid] = 0;
      passes[bid] = 0;
    }
    if (ok) {
      passes[bid] += 1;
      if (state[bid] === "unhealthy" && passes[bid] >= healthyThreshold) {
        state[bid] = "healthy";
      }
    } else {
      fails[bid] += 1;
      if (state[bid] === "healthy" && fails[bid] >= unhealthyThreshold) {
        state[bid] = "unhealthy";
      }
    }
  }
  return state;
}
""",
                "typescript": r"""function evaluateBackendHealth(
  backends: string[],
  probes: [string, boolean][],
  unhealthyThreshold: number,
  healthyThreshold: number
): Record<string, string> {
  const state: Record<string, string> = {};
  const fails: Record<string, number> = {};
  const passes: Record<string, number> = {};
  for (const b of backends) {
    state[b] = "healthy";
    fails[b] = 0;
    passes[b] = 0;
  }
  for (const [bid, ok] of probes) {
    if (!Object.prototype.hasOwnProperty.call(state, bid)) {
      state[bid] = "healthy";
      fails[bid] = 0;
      passes[bid] = 0;
    }
    if (ok) {
      passes[bid] += 1;
      if (state[bid] === "unhealthy" && passes[bid] >= healthyThreshold) {
        state[bid] = "healthy";
      }
    } else {
      fails[bid] += 1;
      if (state[bid] === "healthy" && fails[bid] >= unhealthyThreshold) {
        state[bid] = "unhealthy";
      }
    }
  }
  return state;
}
""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing smooth weighted round-robin router is pre-loaded in the editor, but traffic skews heavily whenever unhealthy nodes are in the pool and equal-weight ties pick in reverse order. "
                "Read the code, run Sample Tests, diagnose the SWRR weight bugs aloud, and fix the router."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份平滑加权轮询（SWRR）路由脚本，但当节点池中存在不健康节点时流量分布会严重失真，且同权重平局选择顺序相反。"
                "请阅读代码、运行示例测试，口头分析总权重计算与平局比较缺陷并修复路由逻辑。"
            ),
            "debug_bugs_rubric": [
                "Computes total_weight across all input backends (including unhealthy ones) instead of summing only active healthy backends with weight > 0.",
                "Uses >= instead of strict > when selecting the highest current_weight backend, breaking ties toward the last backend rather than earliest input order.",
            ],
            "debug_starter_code": {
                "python": r"""def route_weighted_requests(backends: list[dict], request_count: int) -> list[str]:
    active = [
        {"id": b["id"], "weight": b["weight"], "cw": 0}
        for b in backends
        if b.get("healthy") and b.get("weight", 0) > 0
    ]
    if not active or request_count <= 0:
        return []

    total_weight = sum(max(0, b.get("weight", 0)) for b in backends)
    routed: list[str] = []
    for _ in range(request_count):
        best = active[0]
        for b in active:
            b["cw"] += b["weight"]
            if b["cw"] >= best["cw"]:
                best = b
        routed.append(best["id"])
        best["cw"] -= total_weight
    return routed
""",
                "javascript": r"""function routeWeightedRequests(backends, requestCount) {
  const active = backends
    .filter((b) => b.healthy && b.weight > 0)
    .map((b) => ({ id: b.id, weight: b.weight, cw: 0 }));
  if (!active.length || requestCount <= 0) return [];

  const totalWeight = backends.reduce((acc, b) => acc + Math.max(0, b.weight), 0);
  const routed = [];
  for (let i = 0; i < requestCount; i++) {
    let best = null;
    for (const b of active) {
      b.cw += b.weight;
      if (best === null || b.cw >= best.cw) {
        best = b;
      }
    }
    routed.push(best.id);
    best.cw -= totalWeight;
  }
  return routed;
}
""",
                "typescript": r"""function routeWeightedRequests(
  backends: Array<{ id: string; weight: number; healthy: boolean }>,
  requestCount: number
): string[] {
  const active = backends
    .filter((b) => b.healthy && b.weight > 0)
    .map((b) => ({ id: b.id, weight: b.weight, cw: 0 }));
  if (!active.length || requestCount <= 0) return [];

  const totalWeight = backends.reduce((acc, b) => acc + Math.max(0, b.weight), 0);
  const routed: string[] = [];
  for (let i = 0; i < requestCount; i++) {
    let best = active[0];
    for (const b of active) {
      b.cw += b.weight;
      if (b.cw >= best.cw) {
        best = b;
      }
    }
    routed.push(best.id);
    best.cw -= totalWeight;
  }
  return routed;
}
""",
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing canary rollout controller is pre-loaded in the editor, but deployments are rolling back prematurely on the very first error and on 4xx client responses. "
                "Read the code, run Sample Tests, diagnose the rollback-gate bugs aloud, and fix the controller."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份金丝雀发布自动回滚控制脚本，但当前逻辑会在样本不足、遇到 4xx 客户端错误或刚好达到错误率阈值时提前误回滚。"
                "请阅读代码、运行示例测试，口头诊断回滚判定缺陷并修复实现。"
            ),
            "debug_bugs_rubric": [
                "Evaluates rollback immediately without checking canary_total >= min_samples, causing premature rollbacks before minimum sample size is reached.",
                "Counts 4xx statuses (canary_status >= 400) as canary errors instead of counting only 5xx server failures (canary_status >= 500).",
                "Uses inclusive >= instead of strictly greater > for max_error_pct comparison (canary_errors * 100 >= max_error_pct * canary_total).",
            ],
            "debug_starter_code": {
                "python": r"""def simulate_canary_rollout(
    requests: list[dict],
    canary_pct: int,
    min_samples: int,
    max_error_pct: int,
) -> dict:
    routes: list[str] = []
    rolled_back = False
    rollback_at_id = None
    canary_total = 0
    canary_errors = 0

    for req in requests:
        if not rolled_back and req["hash_bucket"] < canary_pct:
            routes.append("canary")
            canary_total += 1
            if req["canary_status"] >= 400:
                canary_errors += 1
            if canary_errors * 100 >= max_error_pct * canary_total:
                rolled_back = True
                rollback_at_id = req["id"]
        else:
            routes.append("stable")

    return {
        "routes": routes,
        "rolled_back": rolled_back,
        "rollback_at_id": rollback_at_id,
        "canary_total": canary_total,
        "canary_errors": canary_errors,
    }
""",
                "javascript": r"""function simulateCanaryRollout(requests, canaryPct, minSamples, maxErrorPct) {
  const routes = [];
  let rolledBack = false;
  let rollbackAtId = null;
  let canaryTotal = 0;
  let canaryErrors = 0;

  for (const req of requests) {
    if (!rolledBack && req.hash_bucket < canaryPct) {
      routes.push("canary");
      canaryTotal += 1;
      if (req.canary_status >= 400) canaryErrors += 1;
      if (canaryErrors * 100 >= maxErrorPct * canaryTotal) {
        rolledBack = true;
        rollbackAtId = req.id;
      }
    } else {
      routes.push("stable");
    }
  }

  return {
    routes,
    rolled_back: rolledBack,
    rollback_at_id: rollbackAtId,
    canary_total: canaryTotal,
    canary_errors: canaryErrors,
  };
}
""",
                "typescript": r"""function simulateCanaryRollout(
  requests: Array<{ id: string; hash_bucket: number; canary_status: number; stable_status: number }>,
  canaryPct: number,
  minSamples: number,
  maxErrorPct: number
): {
  routes: string[];
  rolled_back: boolean;
  rollback_at_id: string | null;
  canary_total: number;
  canary_errors: number;
} {
  const routes: string[] = [];
  let rolledBack = false;
  let rollbackAtId: string | null = null;
  let canaryTotal = 0;
  let canaryErrors = 0;

  for (const req of requests) {
    if (!rolledBack && req.hash_bucket < canaryPct) {
      routes.push("canary");
      canaryTotal += 1;
      if (req.canary_status >= 400) canaryErrors += 1;
      if (canaryErrors * 100 >= maxErrorPct * canaryTotal) {
        rolledBack = true;
        rollbackAtId = req.id;
      }
    } else {
      routes.push("stable");
    }
  }

  return {
    routes,
    rolled_back: rolledBack,
    rollback_at_id: rollbackAtId,
    canary_total: canaryTotal,
    canary_errors: canaryErrors,
  };
}
""",
            },
        },
    },

    # =========================================================================
    # 11. devops-oncall-rotation-mid
    # =========================================================================
    "devops-oncall-rotation-mid": {
        1: {
            "debug_task_note_en": (
                "An existing on-call rotation resolver is pre-loaded in the editor, but queries before schedule launch return an engineer instead of null and handoff boundaries lag by one second. "
                "Read the code, run Sample Tests, diagnose the interval bugs aloud, and fix the resolver."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份主值班人员查询脚本，但它在排班开始前的时间戳没有返回空值，且在换班整点仍返回上一班工程师。"
                "请阅读代码、运行示例测试，口头诊断区间边界缺陷并完成修复。"
            ),
            "debug_bugs_rubric": [
                "Omits the q < start_ts guard and wraps pre-start timestamps backwards modulo roster length instead of returning None/null.",
                "Computes shift index with (q - start_ts - 1) // shift_duration for q > start_ts, treating shifts as right-closed intervals instead of half-open [start, end) intervals.",
            ],
            "debug_starter_code": {
                "python": r"""def resolve_primary_oncall(
    roster: list[str],
    start_ts: int,
    shift_duration: int,
    queries: list[int],
) -> list[str | None]:
    n = len(roster)
    res: list[str | None] = []
    for q in queries:
        if n == 0:
            res.append(None)
        elif q == start_ts:
            res.append(roster[0])
        elif q > start_ts:
            shift_idx = (q - start_ts - 1) // shift_duration
            res.append(roster[shift_idx % n])
        else:
            shift_idx = (q - start_ts) // shift_duration
            res.append(roster[shift_idx % n])
    return res
""",
                "javascript": r"""function resolvePrimaryOncall(roster, startTs, shiftDuration, queries) {
  const n = roster.length;
  return queries.map((q) => {
    if (n === 0) return null;
    if (q === startTs) return roster[0];
    const shiftIdx =
      q > startTs
        ? Math.floor((q - startTs - 1) / shiftDuration)
        : Math.floor((q - startTs) / shiftDuration);
    return roster[((shiftIdx % n) + n) % n];
  });
}
""",
                "typescript": r"""function resolvePrimaryOncall(
  roster: string[],
  startTs: number,
  shiftDuration: number,
  queries: number[]
): Array<string | null> {
  const n = roster.length;
  return queries.map((q) => {
    if (n === 0) return null;
    if (q === startTs) return roster[0];
    const shiftIdx =
      q > startTs
        ? Math.floor((q - startTs - 1) / shiftDuration)
        : Math.floor((q - startTs) / shiftDuration);
    return roster[((shiftIdx % n) + n) % n];
  });
}
""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing shift-override merger is pre-loaded in the editor, but it leaves adjacent intervals for the same responder fragmented and resolves overlapping overrides in the wrong priority order. "
                "Read the code, run Sample Tests, diagnose the interval-merge bugs aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份换班覆盖合并脚本，但它没有合并同一值班人的相邻连续时段，且在多条覆盖重叠时优先级处理有误。"
                "请阅读代码、运行示例测试，口头分析区间合并与覆盖优先级缺陷并修复实现。"
            ),
            "debug_bugs_rubric": [
                "Fails to coalesce contiguous segments owned by the same user, leaving adjacent identical-owner intervals fragmented.",
                "Skips overwriting slots already claimed by an earlier override, violating later-override-wins precedence when multiple overrides overlap.",
            ],
            "debug_starter_code": {
                "python": r"""def apply_shift_overrides(base_shifts: list[list], overrides: list[list]) -> list[list]:
    pts_set: set[int] = set()
    for s, e, _ in base_shifts:
        if s < e:
            pts_set.add(s)
            pts_set.add(e)
    for s, e, _ in overrides:
        if s < e:
            pts_set.add(s)
            pts_set.add(e)

    pts = sorted(pts_set)
    if len(pts) < 2:
        return []

    idx_map = {t: i for i, t in enumerate(pts)}
    owner: list[str | None] = [None] * (len(pts) - 1)
    overridden: list[bool] = [False] * (len(pts) - 1)

    for s, e, user in base_shifts:
        if s < e:
            for i in range(idx_map[s], idx_map[e]):
                owner[i] = user
    for s, e, user in overrides:
        if s < e:
            for i in range(idx_map[s], idx_map[e]):
                if not overridden[i]:
                    owner[i] = user
                    overridden[i] = True

    merged: list[list] = []
    for i, user in enumerate(owner):
        if user is None:
            continue
        merged.append([pts[i], pts[i + 1], user])
    return merged
""",
                "javascript": r"""function applyShiftOverrides(baseShifts, overrides) {
  const ptsSet = new Set();
  for (const [s, e] of baseShifts) {
    if (s < e) { ptsSet.add(s); ptsSet.add(e); }
  }
  for (const [s, e] of overrides) {
    if (s < e) { ptsSet.add(s); ptsSet.add(e); }
  }
  const pts = [...ptsSet].sort((a, b) => a - b);
  if (pts.length < 2) return [];

  const idxMap = new Map();
  pts.forEach((t, i) => idxMap.set(t, i));
  const owner = new Array(pts.length - 1).fill(null);
  const overridden = new Array(pts.length - 1).fill(false);

  for (const [s, e, user] of baseShifts) {
    if (s < e) {
      for (let i = idxMap.get(s); i < idxMap.get(e); i++) owner[i] = user;
    }
  }
  for (const [s, e, user] of overrides) {
    if (s < e) {
      for (let i = idxMap.get(s); i < idxMap.get(e); i++) {
        if (!overridden[i]) {
          owner[i] = user;
          overridden[i] = true;
        }
      }
    }
  }

  const merged = [];
  for (let i = 0; i < owner.length; i++) {
    const user = owner[i];
    if (user === null) continue;
    merged.push([pts[i], pts[i + 1], user]);
  }
  return merged;
}
""",
                "typescript": r"""function applyShiftOverrides(
  baseShifts: [number, number, string][],
  overrides: [number, number, string][]
): [number, number, string][] {
  const ptsSet = new Set<number>();
  for (const [s, e] of baseShifts) {
    if (s < e) { ptsSet.add(s); ptsSet.add(e); }
  }
  for (const [s, e] of overrides) {
    if (s < e) { ptsSet.add(s); ptsSet.add(e); }
  }
  const pts = [...ptsSet].sort((a, b) => a - b);
  if (pts.length < 2) return [];

  const idxMap = new Map<number, number>();
  pts.forEach((t, i) => idxMap.set(t, i));
  const owner: Array<string | null> = new Array(pts.length - 1).fill(null);
  const overridden: boolean[] = new Array(pts.length - 1).fill(false);

  for (const [s, e, user] of baseShifts) {
    if (s < e) {
      for (let i = idxMap.get(s)!; i < idxMap.get(e)!; i++) owner[i] = user;
    }
  }
  for (const [s, e, user] of overrides) {
    if (s < e) {
      for (let i = idxMap.get(s)!; i < idxMap.get(e)!; i++) {
        if (!overridden[i]) {
          owner[i] = user;
          overridden[i] = true;
        }
      }
    }
  }

  const merged: [number, number, string][] = [];
  for (let i = 0; i < owner.length; i++) {
    const user = owner[i];
    if (user === null) continue;
    merged.push([pts[i], pts[i + 1], user]);
  }
  return merged;
}
""",
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing paging escalation simulator is pre-loaded in the editor, but it keeps paging managers even after Tier 1 acknowledges late during Tier 2's window. "
                "Read the code, run Sample Tests, diagnose the ACK-matching and timeout-boundary bugs aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份值班升级告警模拟脚本，但当一级值班人在二级窗口内延迟确认时，它仍会继续向更高级别升级。"
                "请阅读代码、运行示例测试，口头诊断确认归属与超时边界缺陷并完成修复。"
            ),
            "debug_bugs_rubric": [
                "Matches ACKs only against the currently active tier's target (ev.target == target) instead of any previously paged responder (ev.target in paged), ignoring late ACKs from earlier tiers.",
                "Uses a closed upper timeout bound (ev.ts <= window_end) instead of half-open (ev.ts < window_end), allowing an ACK right at the exact timeout boundary to block the next tier page.",
            ],
            "debug_starter_code": {
                "python": r"""def simulate_escalation(
    tiers: list[dict],
    incident_ts: int,
    ack_events: list[dict],
    max_cycles: int,
) -> dict:
    if not tiers or max_cycles <= 0:
        return {"pages": [], "acknowledged": False, "acked_by": None, "acked_at": None}

    sorted_acks = sorted(ack_events, key=lambda e: (e["ts"], e["target"]))
    pages: list[dict] = []
    cur_ts = incident_ts

    for cycle in range(1, max_cycles + 1):
        for idx, tier in enumerate(tiers):
            target = tier["target"]
            timeout = tier["timeout"]
            pages.append({"ts": cur_ts, "target": target, "tier": idx + 1, "cycle": cycle})

            window_end = cur_ts + timeout
            for ev in sorted_acks:
                if cur_ts <= ev["ts"] <= window_end and ev["target"] == target:
                    return {
                        "pages": pages,
                        "acknowledged": True,
                        "acked_by": ev["target"],
                        "acked_at": ev["ts"],
                    }
            cur_ts = window_end

    return {"pages": pages, "acknowledged": False, "acked_by": None, "acked_at": None}
""",
                "javascript": r"""function simulateEscalation(tiers, incidentTs, ackEvents, maxCycles) {
  if (!tiers.length || maxCycles <= 0) {
    return { pages: [], acknowledged: false, acked_by: null, acked_at: null };
  }
  const sortedAcks = [...ackEvents].sort((a, b) =>
    a.ts !== b.ts ? a.ts - b.ts : a.target < b.target ? -1 : a.target > b.target ? 1 : 0
  );
  const pages = [];
  let curTs = incidentTs;

  for (let cycle = 1; cycle <= maxCycles; cycle++) {
    for (let idx = 0; idx < tiers.length; idx++) {
      const { target, timeout } = tiers[idx];
      pages.push({ ts: curTs, target, tier: idx + 1, cycle });
      const windowEnd = curTs + timeout;
      for (const ev of sortedAcks) {
        if (ev.ts >= curTs && ev.ts <= windowEnd && ev.target === target) {
          return { pages, acknowledged: true, acked_by: ev.target, acked_at: ev.ts };
        }
      }
      curTs = windowEnd;
    }
  }
  return { pages, acknowledged: false, acked_by: null, acked_at: null };
}
""",
                "typescript": r"""function simulateEscalation(
  tiers: Array<{ target: string; timeout: number }>,
  incidentTs: number,
  ackEvents: Array<{ target: string; ts: number }>,
  maxCycles: number
): {
  pages: Array<{ ts: number; target: string; tier: number; cycle: number }>;
  acknowledged: boolean;
  acked_by: string | null;
  acked_at: number | null;
} {
  if (!tiers.length || maxCycles <= 0) {
    return { pages: [], acknowledged: false, acked_by: null, acked_at: null };
  }
  const sortedAcks = [...ackEvents].sort((a, b) =>
    a.ts !== b.ts ? a.ts - b.ts : a.target < b.target ? -1 : a.target > b.target ? 1 : 0
  );
  const pages: Array<{ ts: number; target: string; tier: number; cycle: number }> = [];
  let curTs = incidentTs;

  for (let cycle = 1; cycle <= maxCycles; cycle++) {
    for (let idx = 0; idx < tiers.length; idx++) {
      const { target, timeout } = tiers[idx];
      pages.push({ ts: curTs, target, tier: idx + 1, cycle });
      const windowEnd = curTs + timeout;
      for (const ev of sortedAcks) {
        if (ev.ts >= curTs && ev.ts <= windowEnd && ev.target === target) {
          return { pages, acknowledged: true, acked_by: ev.target, acked_at: ev.ts };
        }
      }
      curTs = windowEnd;
    }
  }
  return { pages, acknowledged: false, acked_by: null, acked_at: null };
}
""",
            },
        },
    },

    # =========================================================================
    # 12. devops-autoscaler-hpa-senior
    # =========================================================================
    "devops-autoscaler-hpa-senior": {
        1: {
            "debug_task_note_en": (
                "An existing Kubernetes HPA replica calculator is pre-loaded in the editor, but deployments are flapping at exact tolerance boundaries and under-scaling on fractional utilization ratios. "
                "Read the code, run Sample Tests, diagnose the math bugs aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份 HPA 目标副本数计算脚本，但它在刚好达到容差边界时会触发不必要扩容，且对非整除负载比例存在向下取整欠配问题。"
                "请阅读代码、运行示例测试，口头诊断死区判断与取整缺陷并修复实现。"
            ),
            "debug_bugs_rubric": [
                "Uses strict < instead of inclusive <= for the tolerance deadband (abs(cur - tgt) * 100 < tolerance_pct * tgt), scaling unnecessarily right at the tolerance boundary.",
                "Truncates replica proposals via integer floor division instead of ceiling division ((num + tgt - 1) // tgt), under-provisioning fractional demand.",
            ],
            "debug_starter_code": {
                "python": r"""def compute_hpa_desired(
    current_replicas: int,
    metrics: list[dict],
    min_replicas: int,
    max_replicas: int,
    tolerance_pct: int,
) -> int:
    if not metrics:
        desired = current_replicas
    else:
        proposals: list[int] = []
        for m in metrics:
            cur = m["current"]
            tgt = m["target"]
            if abs(cur - tgt) * 100 < tolerance_pct * tgt:
                proposals.append(current_replicas)
            else:
                num = current_replicas * cur
                prop = num // tgt
                proposals.append(prop)
        desired = max(proposals)

    return max(min_replicas, min(max_replicas, desired))
""",
                "javascript": r"""function computeHpaDesired(currentReplicas, metrics, minReplicas, maxReplicas, tolerancePct) {
  let desired;
  if (!metrics.length) {
    desired = currentReplicas;
  } else {
    desired = -1;
    for (const m of metrics) {
      const cur = m.current;
      const tgt = m.target;
      let prop;
      if (Math.abs(cur - tgt) * 100 < tolerancePct * tgt) {
        prop = currentReplicas;
      } else {
        const num = currentReplicas * cur;
        prop = Math.floor(num / tgt);
      }
      if (prop > desired) desired = prop;
    }
  }
  return Math.max(minReplicas, Math.min(maxReplicas, desired));
}
""",
                "typescript": r"""function computeHpaDesired(
  currentReplicas: number,
  metrics: Array<{ name: string; current: number; target: number }>,
  minReplicas: number,
  maxReplicas: number,
  tolerancePct: number
): number {
  let desired: number;
  if (!metrics.length) {
    desired = currentReplicas;
  } else {
    desired = -1;
    for (const m of metrics) {
      const cur = m.current;
      const tgt = m.target;
      let prop: number;
      if (Math.abs(cur - tgt) * 100 < tolerancePct * tgt) {
        prop = currentReplicas;
      } else {
        const num = currentReplicas * cur;
        prop = Math.floor(num / tgt);
      }
      if (prop > desired) desired = prop;
    }
  }
  return Math.max(minReplicas, Math.min(maxReplicas, desired));
}
""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing HPA scale-down stabilization simulator is pre-loaded in the editor, but clusters are accidentally scaling UP during traffic drops and holding peak replicas one tick too long. "
                "Read the code, run Sample Tests, diagnose the window bugs aloud, and fix the controller."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份 HPA 缩容稳定窗口模拟脚本，但在流量下降周期它会意外继续扩容，并且将峰值副本多保持了一个周期。"
                "请阅读代码、运行示例测试，口头分析稳定窗口与缩容目标计算缺陷并完成修复。"
            ),
            "debug_bugs_rubric": [
                "Sets target = stabilized_down directly when rec < cur instead of min(cur, stabilized_down), causing a past spike in history to scale replicas UP on a scale-down tick.",
                "Looks back win + 1 entries in clamped_history instead of win entries, delaying scale-down by one extra tick.",
            ],
            "debug_starter_code": {
                "python": r"""def simulate_hpa_stabilization(
    initial_replicas: int,
    desired_series: list[int],
    scale_down_window: int,
    max_scale_up_step: int,
    max_scale_down_step: int,
    min_replicas: int,
    max_replicas: int,
) -> list[int]:
    cur = initial_replicas
    win = max(1, scale_down_window)
    clamped_history: list[int] = []
    out: list[int] = []

    for raw in desired_series:
        rec = max(min_replicas, min(max_replicas, raw))
        clamped_history.append(rec)
        stabilized_down = max(clamped_history[-(win + 1) :])

        if rec > cur:
            target = rec
        elif rec < cur:
            target = stabilized_down
        else:
            target = cur

        if target > cur:
            nxt = min(target, cur + max_scale_up_step)
        elif target < cur:
            nxt = max(target, cur - max_scale_down_step)
        else:
            nxt = cur

        nxt = max(min_replicas, min(max_replicas, nxt))
        out.append(nxt)
        cur = nxt

    return out
""",
                "javascript": r"""function simulateHpaStabilization(
  initialReplicas,
  desiredSeries,
  scaleDownWindow,
  maxScaleUpStep,
  maxScaleDownStep,
  minReplicas,
  maxReplicas
) {
  let cur = initialReplicas;
  const win = Math.max(1, scaleDownWindow);
  const history = [];
  const out = [];

  for (const raw of desiredSeries) {
    const rec = Math.max(minReplicas, Math.min(maxReplicas, raw));
    history.push(rec);
    const startIdx = Math.max(0, history.length - (win + 1));
    let stabilizedDown = history[startIdx];
    for (let i = startIdx + 1; i < history.length; i++) {
      if (history[i] > stabilizedDown) stabilizedDown = history[i];
    }

    let target = cur;
    if (rec > cur) target = rec;
    else if (rec < cur) target = stabilizedDown;

    let nxt = cur;
    if (target > cur) nxt = Math.min(target, cur + maxScaleUpStep);
    else if (target < cur) nxt = Math.max(target, cur - maxScaleDownStep);

    nxt = Math.max(minReplicas, Math.min(maxReplicas, nxt));
    out.push(nxt);
    cur = nxt;
  }
  return out;
}
""",
                "typescript": r"""function simulateHpaStabilization(
  initialReplicas: number,
  desiredSeries: number[],
  scaleDownWindow: number,
  maxScaleUpStep: number,
  maxScaleDownStep: number,
  minReplicas: number,
  maxReplicas: number
): number[] {
  let cur = initialReplicas;
  const win = Math.max(1, scaleDownWindow);
  const history: number[] = [];
  const out: number[] = [];

  for (const raw of desiredSeries) {
    const rec = Math.max(minReplicas, Math.min(maxReplicas, raw));
    history.push(rec);
    const startIdx = Math.max(0, history.length - (win + 1));
    let stabilizedDown = history[startIdx];
    for (let i = startIdx + 1; i < history.length; i++) {
      if (history[i] > stabilizedDown) stabilizedDown = history[i];
    }

    let target = cur;
    if (rec > cur) target = rec;
    else if (rec < cur) target = stabilizedDown;

    let nxt = cur;
    if (target > cur) nxt = Math.min(target, cur + maxScaleUpStep);
    else if (target < cur) nxt = Math.max(target, cur - maxScaleDownStep);

    nxt = Math.max(minReplicas, Math.min(maxReplicas, nxt));
    out.push(nxt);
    cur = nxt;
  }
  return out;
}
""",
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing warm-pool node capacity planner is pre-loaded in the editor, but expired scheduled floors stay active at end_min and zero-replica workloads can falsely fail scheduling. "
                "Read the code, run Sample Tests, diagnose the scheduling bugs aloud, and fix the planner."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份预热池节点容量规划脚本，但它会在预热窗口结束边界继续生效，且可能因零副本工作负载或排序不完整导致节点规划错误。"
                "请阅读代码、运行示例测试，口头诊断时间窗口与装箱缺陷并修复实现。"
            ),
            "debug_bugs_rubric": [
                "Uses an inclusive upper bound (start_min <= timestamp_min <= end_min) instead of half-open (< end_min), keeping expired warm-pool schedules active right at end_min.",
                "Rejects oversized pod dimensions (pod_cpu > node_cpu or pod_mem > node_mem) even when effective_replicas == 0.",
                "Sorts pods only by CPU descending without breaking ties by memory descending for deterministic 2D FFD placement.",
            ],
            "debug_starter_code": {
                "python": r"""def plan_warm_pool_nodes(
    workloads: list[dict],
    timestamp_min: int,
    node_cpu: int,
    node_mem: int,
) -> dict:
    eff_map: dict[str, int] = {}
    pods: list[tuple[int, int]] = []
    impossible = False

    for w in workloads:
        warm_floor = 0
        for s in w.get("schedules", []):
            if s["start_min"] <= timestamp_min <= s["end_min"]:
                if s["min_replicas"] > warm_floor:
                    warm_floor = s["min_replicas"]
        eff = max(w["hpa_replicas"], warm_floor)
        eff_map[w["name"]] = eff
        if w["pod_cpu"] > node_cpu or w["pod_mem"] > node_mem:
            impossible = True
        elif eff > 0:
            for _ in range(eff):
                pods.append((w["pod_cpu"], w["pod_mem"]))

    if impossible:
        return {"effective_replicas": eff_map, "nodes_needed": -1}

    pods.sort(key=lambda p: -p[0])
    nodes: list[list[int]] = []
    for cpu, mem in pods:
        placed = False
        for node in nodes:
            if node[0] >= cpu and node[1] >= mem:
                node[0] -= cpu
                node[1] -= mem
                placed = True
                break
        if not placed:
            nodes.append([node_cpu - cpu, node_mem - mem])

    return {"effective_replicas": eff_map, "nodes_needed": len(nodes)}
""",
                "javascript": r"""function planWarmPoolNodes(workloads, timestampMin, nodeCpu, nodeMem) {
  const effMap = {};
  const pods = [];
  let impossible = false;

  for (const w of workloads) {
    let warmFloor = 0;
    for (const s of w.schedules || []) {
      if (s.start_min <= timestampMin && timestampMin <= s.end_min) {
        if (s.min_replicas > warmFloor) warmFloor = s.min_replicas;
      }
    }
    const eff = Math.max(w.hpa_replicas, warmFloor);
    effMap[w.name] = eff;
    if (w.pod_cpu > nodeCpu || w.pod_mem > nodeMem) {
      impossible = true;
    } else if (eff > 0) {
      for (let i = 0; i < eff; i++) {
        pods.push([w.pod_cpu, w.pod_mem]);
      }
    }
  }

  if (impossible) return { effective_replicas: effMap, nodes_needed: -1 };

  pods.sort((a, b) => b[0] - a[0]);
  const nodes = [];
  for (const [cpu, mem] of pods) {
    let placed = false;
    for (const node of nodes) {
      if (node[0] >= cpu && node[1] >= mem) {
        node[0] -= cpu;
        node[1] -= mem;
        placed = true;
        break;
      }
    }
    if (!placed) nodes.push([nodeCpu - cpu, nodeMem - mem]);
  }
  return { effective_replicas: effMap, nodes_needed: nodes.length };
}
""",
                "typescript": r"""function planWarmPoolNodes(
  workloads: Array<{
    name: string;
    hpa_replicas: number;
    pod_cpu: number;
    pod_mem: number;
    schedules: Array<{ start_min: number; end_min: number; min_replicas: number }>;
  }>,
  timestampMin: number,
  nodeCpu: number,
  nodeMem: number
): { effective_replicas: Record<string, number>; nodes_needed: number } {
  const effMap: Record<string, number> = {};
  const pods: [number, number][] = [];
  let impossible = false;

  for (const w of workloads) {
    let warmFloor = 0;
    for (const s of w.schedules || []) {
      if (s.start_min <= timestampMin && timestampMin <= s.end_min) {
        if (s.min_replicas > warmFloor) warmFloor = s.min_replicas;
      }
    }
    const eff = Math.max(w.hpa_replicas, warmFloor);
    effMap[w.name] = eff;
    if (w.pod_cpu > nodeCpu || w.pod_mem > nodeMem) {
      impossible = true;
    } else if (eff > 0) {
      for (let i = 0; i < eff; i++) {
        pods.push([w.pod_cpu, w.pod_mem]);
      }
    }
  }

  if (impossible) return { effective_replicas: effMap, nodes_needed: -1 };

  pods.sort((a, b) => b[0] - a[0]);
  const nodes: [number, number][] = [];
  for (const [cpu, mem] of pods) {
    let placed = false;
    for (const node of nodes) {
      if (node[0] >= cpu && node[1] >= mem) {
        node[0] -= cpu;
        node[1] -= mem;
        placed = true;
        break;
      }
    }
    if (!placed) nodes.push([nodeCpu - cpu, nodeMem - mem]);
  }
  return { effective_replicas: effMap, nodes_needed: nodes.length };
}
""",
            },
        },
    },

    # =========================================================================
    # 13. devops-chaos-blast-senior
    # =========================================================================
    "devops-chaos-blast-senior": {
        1: {
            "debug_task_note_en": (
                "An existing chaos blast-radius analyzer is pre-loaded in the editor, but it over-propagates failures past soft bulkheads and lists hard-failed services as degraded too. "
                "Read the code, run Sample Tests, diagnose the graph-propagation bugs aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份混沌工程爆炸半径计算脚本，但它会穿透软依赖舱壁继续传播降级，并把已经完全中断的服务重复归入降级列表。"
                "请阅读代码、运行示例测试，口头诊断依赖传播与集合互斥缺陷并修复代码。"
            ),
            "debug_bugs_rubric": [
                "Does not exclude services already in outage when collecting degraded callers from soft edges, reporting dual hard+soft callers in both lists.",
                "Propagates hard callers transitively out of degraded services, leaking failures past the soft-dependency bulkhead boundary.",
            ],
            "debug_starter_code": {
                "python": r"""from collections import deque


def compute_blast_radius(dependencies: list[dict], failed_services: list[str]) -> dict[str, list[str]]:
    hard_rev: dict[str, list[str]] = {}
    soft_rev: dict[str, list[str]] = {}
    for edge in dependencies:
        dep = edge["depends_on"]
        svc = edge["service"]
        if edge["type"] == "hard":
            hard_rev.setdefault(dep, []).append(svc)
        elif edge["type"] == "soft":
            soft_rev.setdefault(dep, []).append(svc)

    outage: set[str] = set(failed_services)
    q = deque(outage)
    while q:
        cur = q.popleft()
        for caller in hard_rev.get(cur, []):
            if caller not in outage:
                outage.add(caller)
                q.append(caller)

    degraded: set[str] = set()
    dq: deque[str] = deque()
    for failed_node in outage:
        for caller in soft_rev.get(failed_node, []):
            if caller not in degraded:
                degraded.add(caller)
                dq.append(caller)

    while dq:
        cur = dq.popleft()
        for caller in hard_rev.get(cur, []):
            if caller not in degraded:
                degraded.add(caller)
                dq.append(caller)

    return {"outage": sorted(outage), "degraded": sorted(degraded)}
""",
                "javascript": r"""function computeBlastRadius(dependencies, failedServices) {
  const hardRev = new Map();
  const softRev = new Map();
  for (const edge of dependencies) {
    const target = edge.type === "hard" ? hardRev : edge.type === "soft" ? softRev : null;
    if (!target) continue;
    if (!target.has(edge.depends_on)) target.set(edge.depends_on, []);
    target.get(edge.depends_on).push(edge.service);
  }

  const outage = new Set(failedServices);
  const queue = [...outage];
  for (let i = 0; i < queue.length; i++) {
    const cur = queue[i];
    for (const caller of hardRev.get(cur) || []) {
      if (!outage.has(caller)) {
        outage.add(caller);
        queue.push(caller);
      }
    }
  }

  const degraded = new Set();
  const dQueue = [];
  for (const node of outage) {
    for (const caller of softRev.get(node) || []) {
      if (!degraded.has(caller)) {
        degraded.add(caller);
        dQueue.push(caller);
      }
    }
  }
  for (let i = 0; i < dQueue.length; i++) {
    const cur = dQueue[i];
    for (const caller of hardRev.get(cur) || []) {
      if (!degraded.has(caller)) {
        degraded.add(caller);
        dQueue.push(caller);
      }
    }
  }

  return { outage: [...outage].sort(), degraded: [...degraded].sort() };
}
""",
                "typescript": r"""function computeBlastRadius(
  dependencies: Array<{ service: string; depends_on: string; type: string }>,
  failedServices: string[]
): { outage: string[]; degraded: string[] } {
  const hardRev = new Map<string, string[]>();
  const softRev = new Map<string, string[]>();
  for (const edge of dependencies) {
    const target = edge.type === "hard" ? hardRev : edge.type === "soft" ? softRev : null;
    if (!target) continue;
    if (!target.has(edge.depends_on)) target.set(edge.depends_on, []);
    target.get(edge.depends_on)!.push(edge.service);
  }

  const outage = new Set<string>(failedServices);
  const queue: string[] = [...outage];
  for (let i = 0; i < queue.length; i++) {
    const cur = queue[i];
    for (const caller of hardRev.get(cur) || []) {
      if (!outage.has(caller)) {
        outage.add(caller);
        queue.push(caller);
      }
    }
  }

  const degraded = new Set<string>();
  const dQueue: string[] = [];
  for (const node of outage) {
    for (const caller of softRev.get(node) || []) {
      if (!degraded.has(caller)) {
        degraded.add(caller);
        dQueue.push(caller);
      }
    }
  }
  for (let i = 0; i < dQueue.length; i++) {
    const cur = dQueue[i];
    for (const caller of hardRev.get(cur) || []) {
      if (!degraded.has(caller)) {
        degraded.add(caller);
        dQueue.push(caller);
      }
    }
  }

  return { outage: [...outage].sort(), degraded: [...degraded].sort() };
}
""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing single-point-of-failure ranker is pre-loaded in the editor, but every service's impact score is off by one and tied services are ranked in the wrong priority order. "
                "Read the code, run Sample Tests, diagnose the counting and sorting bugs aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份单点故障（SPOF）影响排行脚本，但每个服务的中断计数都少算了自身，且同影响分数的服务排序与平局规则不正确。"
                "请阅读代码、运行示例测试，口头诊断计数与排序缺陷并完成修复。"
            ),
            "debug_bugs_rubric": [
                "Excludes the initially failed service itself from outage_count (len(outage) - 1), under-reporting both outage_count and total_impact by 1.",
                "Breaks total_impact ties by degraded_count descending instead of outage_count descending, and omits alphabetical service name tie-breaking.",
            ],
            "debug_starter_code": {
                "python": r"""from collections import deque


def rank_spof_services(services: list[str], dependencies: list[dict]) -> list[dict]:
    hard_rev: dict[str, list[str]] = {}
    soft_rev: dict[str, list[str]] = {}
    for edge in dependencies:
        dep = edge["depends_on"]
        svc = edge["service"]
        if edge["type"] == "hard":
            hard_rev.setdefault(dep, []).append(svc)
        elif edge["type"] == "soft":
            soft_rev.setdefault(dep, []).append(svc)

    results: list[dict] = []
    for svc in services:
        outage = {svc}
        q = deque([svc])
        while q:
            cur = q.popleft()
            for caller in hard_rev.get(cur, []):
                if caller not in outage:
                    outage.add(caller)
                    q.append(caller)

        degraded: set[str] = set()
        for node in outage:
            for caller in soft_rev.get(node, []):
                if caller not in outage:
                    degraded.add(caller)

        oc = len(outage) - 1
        dc = len(degraded)
        results.append(
            {
                "service": svc,
                "outage_count": oc,
                "degraded_count": dc,
                "total_impact": oc + dc,
            }
        )

    results.sort(key=lambda r: (-r["total_impact"], -r["degraded_count"]))
    return results
""",
                "javascript": r"""function rankSpofServices(services, dependencies) {
  const hardRev = new Map();
  const softRev = new Map();
  for (const edge of dependencies) {
    const target = edge.type === "hard" ? hardRev : edge.type === "soft" ? softRev : null;
    if (!target) continue;
    if (!target.has(edge.depends_on)) target.set(edge.depends_on, []);
    target.get(edge.depends_on).push(edge.service);
  }

  const results = services.map((svc) => {
    const outage = new Set([svc]);
    const queue = [svc];
    for (let i = 0; i < queue.length; i++) {
      const cur = queue[i];
      for (const caller of hardRev.get(cur) || []) {
        if (!outage.has(caller)) {
          outage.add(caller);
          queue.push(caller);
        }
      }
    }
    const degraded = new Set();
    for (const node of outage) {
      for (const caller of softRev.get(node) || []) {
        if (!outage.has(caller)) degraded.add(caller);
      }
    }
    const oc = outage.size - 1;
    const dc = degraded.size;
    return { service: svc, outage_count: oc, degraded_count: dc, total_impact: oc + dc };
  });

  results.sort((a, b) => {
    if (b.total_impact !== a.total_impact) return b.total_impact - a.total_impact;
    return b.degraded_count - a.degraded_count;
  });
  return results;
}
""",
                "typescript": r"""function rankSpofServices(
  services: string[],
  dependencies: Array<{ service: string; depends_on: string; type: string }>
): Array<{ service: string; outage_count: number; degraded_count: number; total_impact: number }> {
  const hardRev = new Map<string, string[]>();
  const softRev = new Map<string, string[]>();
  for (const edge of dependencies) {
    const target = edge.type === "hard" ? hardRev : edge.type === "soft" ? softRev : null;
    if (!target) continue;
    if (!target.has(edge.depends_on)) target.set(edge.depends_on, []);
    target.get(edge.depends_on)!.push(edge.service);
  }

  const results = services.map((svc) => {
    const outage = new Set<string>([svc]);
    const queue: string[] = [svc];
    for (let i = 0; i < queue.length; i++) {
      const cur = queue[i];
      for (const caller of hardRev.get(cur) || []) {
        if (!outage.has(caller)) {
          outage.add(caller);
          queue.push(caller);
        }
      }
    }
    const degraded = new Set<string>();
    for (const node of outage) {
      for (const caller of softRev.get(node) || []) {
        if (!outage.has(caller)) degraded.add(caller);
      }
    }
    const oc = outage.size - 1;
    const dc = degraded.size;
    return { service: svc, outage_count: oc, degraded_count: dc, total_impact: oc + dc };
  });

  results.sort((a, b) => {
    if (b.total_impact !== a.total_impact) return b.total_impact - a.total_impact;
    return b.degraded_count - a.degraded_count;
  });
  return results;
}
""",
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing AZ-failover quorum validator is pre-loaded in the editor, but it flags resilient stacks with soft Tier-2 dependencies and includes Tier-2 services in Tier-1 outage reports. "
                "Read the code, run Sample Tests, diagnose the propagation and tier-filtering bugs aloud, and fix it."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份可用区容灾仲裁校验脚本，但它会把对非核心服务的软依赖故障也传播到一级服务，且在脆弱可用区报告中混入了二级服务。"
                "请阅读代码、运行示例测试，口头诊断依赖传播与服务等级过滤缺陷并修复代码。"
            ),
            "debug_bugs_rubric": [
                "Propagates both 'hard' and 'soft' dependency edges into outage instead of only 'hard' edges, causing soft dependencies on fragile Tier-2 services to fail Tier-1 resilience checks.",
                "Reports all failed services in vulnerable_azs[az] instead of filtering strictly to Tier-1 services.",
            ],
            "debug_starter_code": {
                "python": r"""from collections import deque


def validate_az_quorum(services: list[dict], dependencies: list[dict]) -> dict:
    dep_rev: dict[str, list[str]] = {}
    for edge in dependencies:
        dep_rev.setdefault(edge["depends_on"], []).append(edge["service"])

    all_azs: set[str] = set()
    totals: dict[str, int] = {}
    for s in services:
        name = s["name"]
        az_map = s.get("az_replicas", {})
        totals[name] = sum(az_map.values())
        all_azs.update(az_map.keys())

    vulnerable: dict[str, list[str]] = {}
    for az in sorted(all_azs):
        outage: set[str] = set()
        for s in services:
            name = s["name"]
            surviving = totals[name] - s.get("az_replicas", {}).get(az, 0)
            if surviving < s["min_quorum"]:
                outage.add(name)

        q = deque(outage)
        while q:
            cur = q.popleft()
            for caller in dep_rev.get(cur, []):
                if caller not in outage:
                    outage.add(caller)
                    q.append(caller)

        failed = sorted(outage)
        if failed:
            vulnerable[az] = failed

    return {"resilient": len(vulnerable) == 0, "vulnerable_azs": vulnerable}
""",
                "javascript": r"""function validateAzQuorum(services, dependencies) {
  const depRev = new Map();
  for (const edge of dependencies) {
    if (!depRev.has(edge.depends_on)) depRev.set(edge.depends_on, []);
    depRev.get(edge.depends_on).push(edge.service);
  }

  const allAzs = new Set();
  const totals = new Map();
  for (const s of services) {
    let tot = 0;
    for (const [az, cnt] of Object.entries(s.az_replicas || {})) {
      allAzs.add(az);
      tot += cnt;
    }
    totals.set(s.name, tot);
  }

  const vulnerable = {};
  for (const az of [...allAzs].sort()) {
    const outage = new Set();
    for (const s of services) {
      const lost = (s.az_replicas && s.az_replicas[az]) || 0;
      if (totals.get(s.name) - lost < s.min_quorum) {
        outage.add(s.name);
      }
    }
    const queue = [...outage];
    for (let i = 0; i < queue.length; i++) {
      const cur = queue[i];
      for (const caller of depRev.get(cur) || []) {
        if (!outage.has(caller)) {
          outage.add(caller);
          queue.push(caller);
        }
      }
    }
    const failed = [...outage].sort();
    if (failed.length) vulnerable[az] = failed;
  }

  return { resilient: Object.keys(vulnerable).length === 0, vulnerable_azs: vulnerable };
}
""",
                "typescript": r"""function validateAzQuorum(
  services: Array<{ name: string; tier: number; min_quorum: number; az_replicas: Record<string, number> }>,
  dependencies: Array<{ service: string; depends_on: string; type: string }>
): { resilient: boolean; vulnerable_azs: Record<string, string[]> } {
  const depRev = new Map<string, string[]>();
  for (const edge of dependencies) {
    if (!depRev.has(edge.depends_on)) depRev.set(edge.depends_on, []);
    depRev.get(edge.depends_on)!.push(edge.service);
  }

  const allAzs = new Set<string>();
  const totals = new Map<string, number>();
  for (const s of services) {
    let tot = 0;
    for (const [az, cnt] of Object.entries(s.az_replicas || {})) {
      allAzs.add(az);
      tot += cnt;
    }
    totals.set(s.name, tot);
  }

  const vulnerable: Record<string, string[]> = {};
  for (const az of [...allAzs].sort()) {
    const outage = new Set<string>();
    for (const s of services) {
      const lost = (s.az_replicas && s.az_replicas[az]) || 0;
      if (totals.get(s.name)! - lost < s.min_quorum) {
        outage.add(s.name);
      }
    }
    const queue: string[] = [...outage];
    for (let i = 0; i < queue.length; i++) {
      const cur = queue[i];
      for (const caller of depRev.get(cur) || []) {
        if (!outage.has(caller)) {
          outage.add(caller);
          queue.push(caller);
        }
      }
    }
    const failed = [...outage].sort();
    if (failed.length) vulnerable[az] = failed;
  }

  return { resilient: Object.keys(vulnerable).length === 0, vulnerable_azs: vulnerable };
}
""",
            },
        },
    },

    # =========================================================================
    # 14. devops-terraform-plan-senior
    # =========================================================================
    "devops-terraform-plan-senior": {
        1: {
            "debug_task_note_en": (
                "An existing Terraform plan diff classifier is pre-loaded in the editor, but it silently reports no_op when a resource type changes or a ForceNew attribute is newly added. "
                "Read the code, run Sample Tests, diagnose the diffing bugs aloud, and fix the classifier."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份 Terraform 计划差异分类脚本，但当资源类型发生变化或新增/删除 ForceNew 属性键时，它会错误地判定为 no_op。"
                "请阅读代码、运行示例测试，口头诊断属性比对与类型检查缺陷并修复实现。"
            ),
            "debug_bugs_rubric": [
                "Omits checking whether a resource's 'type' changed (d_res.type != l_res.type), missing mandatory 'replace' actions when resource type changes.",
                "Iterates only over the intersection of attribute keys present in both desired and live_state instead of their union, ignoring added or removed ForceNew attributes.",
            ],
            "debug_starter_code": {
                "python": r"""def classify_iac_diff(
    desired: dict[str, dict],
    live_state: dict[str, dict],
    force_new_keys: dict[str, list[str]],
) -> dict[str, str]:
    def deep_equal(a, b) -> bool:
        if type(a) is not type(b):
            return False
        if isinstance(a, dict):
            if a.keys() != b.keys():
                return False
            return all(deep_equal(a[k], b[k]) for k in a)
        if isinstance(a, list):
            if len(a) != len(b):
                return False
            return all(deep_equal(x, y) for x, y in zip(a, b))
        return a == b

    result: dict[str, str] = {}
    all_ids = set(desired.keys()) | set(live_state.keys())
    for rid in all_ids:
        in_des = rid in desired
        in_live = rid in live_state
        if in_des and not in_live:
            result[rid] = "create"
        elif in_live and not in_des:
            result[rid] = "destroy"
        else:
            d_res = desired[rid]
            l_res = live_state[rid]
            d_attrs = d_res.get("attrs", {})
            l_attrs = l_res.get("attrs", {})
            changed_keys: set[str] = set()
            for k in set(d_attrs.keys()) & set(l_attrs.keys()):
                if not deep_equal(d_attrs[k], l_attrs[k]):
                    changed_keys.add(k)
            if not changed_keys:
                result[rid] = "no_op"
            else:
                immutable = set(force_new_keys.get(d_res["type"], []))
                result[rid] = "replace" if (changed_keys & immutable) else "update_in_place"
    return result
""",
                "javascript": r"""function classifyIacDiff(desired, liveState, forceNewKeys) {
  const isPlainObj = (v) => v !== null && typeof v === "object" && !Array.isArray(v);
  const deepEqual = (a, b) => {
    if (a === b) return true;
    if (typeof a !== typeof b || a === null || b === null) return false;
    if (Array.isArray(a) !== Array.isArray(b)) return false;
    if (Array.isArray(a)) return a.length === b.length && a.every((v, i) => deepEqual(v, b[i]));
    if (isPlainObj(a) && isPlainObj(b)) {
      const ka = Object.keys(a);
      const kb = Object.keys(b);
      return ka.length === kb.length && ka.every((k) => Object.prototype.hasOwnProperty.call(b, k) && deepEqual(a[k], b[k]));
    }
    return false;
  };

  const result = {};
  const allIds = new Set([...Object.keys(desired), ...Object.keys(liveState)]);
  for (const rid of allIds) {
    const inDes = Object.prototype.hasOwnProperty.call(desired, rid);
    const inLive = Object.prototype.hasOwnProperty.call(liveState, rid);
    if (inDes && !inLive) {
      result[rid] = "create";
    } else if (inLive && !inDes) {
      result[rid] = "destroy";
    } else {
      const dRes = desired[rid];
      const lRes = liveState[rid];
      const dAttrs = dRes.attrs || {};
      const lAttrs = lRes.attrs || {};
      const changed = [];
      for (const k of Object.keys(dAttrs)) {
        if (Object.prototype.hasOwnProperty.call(lAttrs, k) && !deepEqual(dAttrs[k], lAttrs[k])) {
          changed.push(k);
        }
      }
      if (!changed.length) {
        result[rid] = "no_op";
      } else {
        const immutable = new Set((forceNewKeys && forceNewKeys[dRes.type]) || []);
        result[rid] = changed.some((k) => immutable.has(k)) ? "replace" : "update_in_place";
      }
    }
  }
  return result;
}
""",
                "typescript": r"""function classifyIacDiff(
  desired: Record<string, { type: string; attrs: Record<string, any> }>,
  liveState: Record<string, { type: string; attrs: Record<string, any> }>,
  forceNewKeys: Record<string, string[]>
): Record<string, string> {
  const isPlainObj = (v: any): v is Record<string, any> =>
    v !== null && typeof v === "object" && !Array.isArray(v);
  const deepEqual = (a: any, b: any): boolean => {
    if (a === b) return true;
    if (typeof a !== typeof b || a === null || b === null) return false;
    if (Array.isArray(a) !== Array.isArray(b)) return false;
    if (Array.isArray(a)) return a.length === b.length && a.every((v, i) => deepEqual(v, b[i]));
    if (isPlainObj(a) && isPlainObj(b)) {
      const ka = Object.keys(a);
      const kb = Object.keys(b);
      return (
        ka.length === kb.length &&
        ka.every((k) => Object.prototype.hasOwnProperty.call(b, k) && deepEqual(a[k], b[k]))
      );
    }
    return false;
  };

  const result: Record<string, string> = {};
  const allIds = new Set<string>([...Object.keys(desired), ...Object.keys(liveState)]);
  for (const rid of allIds) {
    const inDes = Object.prototype.hasOwnProperty.call(desired, rid);
    const inLive = Object.prototype.hasOwnProperty.call(liveState, rid);
    if (inDes && !inLive) {
      result[rid] = "create";
    } else if (inLive && !inDes) {
      result[rid] = "destroy";
    } else {
      const dRes = desired[rid];
      const lRes = liveState[rid];
      const dAttrs = dRes.attrs || {};
      const lAttrs = lRes.attrs || {};
      const changed: string[] = [];
      for (const k of Object.keys(dAttrs)) {
        if (Object.prototype.hasOwnProperty.call(lAttrs, k) && !deepEqual(dAttrs[k], lAttrs[k])) {
          changed.push(k);
        }
      }
      if (!changed.length) {
        result[rid] = "no_op";
      } else {
        const immutable = new Set<string>((forceNewKeys && forceNewKeys[dRes.type]) || []);
        result[rid] = changed.some((k) => immutable.has(k)) ? "replace" : "update_in_place";
      }
    }
  }
  return result;
}
""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing Terraform apply-plan graph builder is pre-loaded in the editor, but it destroys parent dependencies before their dependents and ignores create_before_destroy lifecycles. "
                "Read the code, run Sample Tests, diagnose the DAG edge bugs aloud, and fix the planner."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份 Terraform 执行计划排序脚本，但它会先销毁被依赖的父资源再销毁子资源，且忽略了 create_before_destroy 生命周期标志。"
                "请阅读代码、运行示例测试，口头诊断依赖图方向与替换顺序缺陷并修复代码。"
            ),
            "debug_bugs_rubric": [
                "Adds destroy dependency edges in forward direction (destroy:v -> destroy:u) instead of reverse dependency order (destroy:u -> destroy:v), tearing down dependencies before dependents.",
                "Always adds destroy:rid -> create:rid for 'replace' resources, ignoring create_before_destroy flags.",
            ],
            "debug_starter_code": {
                "python": r"""import heapq


def build_apply_plan(
    actions: dict[str, str],
    dependencies: list[list[str]],
    create_before_destroy: list[str],
) -> list[str]:
    steps: set[str] = set()
    build_step: dict[str, str] = {}
    destroy_step: dict[str, str] = {}
    edges: set[tuple[str, str]] = set()

    for rid, act in actions.items():
        if act == "create":
            s = f"create:{rid}"
            steps.add(s)
            build_step[rid] = s
        elif act == "update_in_place":
            s = f"update:{rid}"
            steps.add(s)
            build_step[rid] = s
        elif act == "destroy":
            s = f"destroy:{rid}"
            steps.add(s)
            destroy_step[rid] = s
        elif act == "replace":
            cs = f"create:{rid}"
            ds = f"destroy:{rid}"
            steps.add(cs)
            steps.add(ds)
            build_step[rid] = cs
            destroy_step[rid] = ds
            edges.add((ds, cs))

    if not steps:
        return []

    for u, v in dependencies:
        if v in build_step and u in build_step:
            edges.add((build_step[v], build_step[u]))
        if u in destroy_step and v in destroy_step:
            edges.add((destroy_step[v], destroy_step[u]))

    indeg = {s: 0 for s in steps}
    adj: dict[str, list[str]] = {s: [] for s in steps}
    for src, dst in edges:
        adj[src].append(dst)
        indeg[dst] += 1

    heap = [s for s, d in indeg.items() if d == 0]
    heapq.heapify(heap)
    order: list[str] = []
    while heap:
        cur = heapq.heappop(heap)
        order.append(cur)
        for nxt in adj[cur]:
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                heapq.heappush(heap, nxt)

    return order if len(order) == len(steps) else []
""",
                "javascript": r"""function buildApplyPlan(actions, dependencies, createBeforeDestroy) {
  const steps = new Set();
  const buildStep = new Map();
  const destroyStep = new Map();
  const edgeKeys = new Set();
  const edges = [];

  const addEdge = (src, dst) => {
    const key = `${src}=>${dst}`;
    if (!edgeKeys.has(key)) {
      edgeKeys.add(key);
      edges.push([src, dst]);
    }
  };

  for (const [rid, act] of Object.entries(actions)) {
    if (act === "create") {
      const s = `create:${rid}`;
      steps.add(s);
      buildStep.set(rid, s);
    } else if (act === "update_in_place") {
      const s = `update:${rid}`;
      steps.add(s);
      buildStep.set(rid, s);
    } else if (act === "destroy") {
      const s = `destroy:${rid}`;
      steps.add(s);
      destroyStep.set(rid, s);
    } else if (act === "replace") {
      const cs = `create:${rid}`;
      const ds = `destroy:${rid}`;
      steps.add(cs);
      steps.add(ds);
      buildStep.set(rid, cs);
      destroyStep.set(rid, ds);
      addEdge(ds, cs);
    }
  }

  if (!steps.size) return [];

  for (const [u, v] of dependencies) {
    if (buildStep.has(v) && buildStep.has(u)) {
      addEdge(buildStep.get(v), buildStep.get(u));
    }
    if (destroyStep.has(u) && destroyStep.has(v)) {
      addEdge(destroyStep.get(v), destroyStep.get(u));
    }
  }

  const indeg = new Map();
  const adj = new Map();
  for (const s of steps) {
    indeg.set(s, 0);
    adj.set(s, []);
  }
  for (const [src, dst] of edges) {
    adj.get(src).push(dst);
    indeg.set(dst, indeg.get(dst) + 1);
  }

  const ready = [...indeg.entries()].filter(([, d]) => d === 0).map(([s]) => s).sort();
  const order = [];
  while (ready.length) {
    const cur = ready.shift();
    order.push(cur);
    let added = false;
    for (const nxt of adj.get(cur)) {
      const nd = indeg.get(nxt) - 1;
      indeg.set(nxt, nd);
      if (nd === 0) {
        ready.push(nxt);
        added = true;
      }
    }
    if (added) ready.sort();
  }

  return order.length === steps.size ? order : [];
}
""",
                "typescript": r"""function buildApplyPlan(
  actions: Record<string, string>,
  dependencies: [string, string][],
  createBeforeDestroy: string[]
): string[] {
  const steps = new Set<string>();
  const buildStep = new Map<string, string>();
  const destroyStep = new Map<string, string>();
  const edgeKeys = new Set<string>();
  const edges: [string, string][] = [];

  const addEdge = (src: string, dst: string): void => {
    const key = `${src}=>${dst}`;
    if (!edgeKeys.has(key)) {
      edgeKeys.add(key);
      edges.push([src, dst]);
    }
  };

  for (const [rid, act] of Object.entries(actions)) {
    if (act === "create") {
      const s = `create:${rid}`;
      steps.add(s);
      buildStep.set(rid, s);
    } else if (act === "update_in_place") {
      const s = `update:${rid}`;
      steps.add(s);
      buildStep.set(rid, s);
    } else if (act === "destroy") {
      const s = `destroy:${rid}`;
      steps.add(s);
      destroyStep.set(rid, s);
    } else if (act === "replace") {
      const cs = `create:${rid}`;
      const ds = `destroy:${rid}`;
      steps.add(cs);
      steps.add(ds);
      buildStep.set(rid, cs);
      destroyStep.set(rid, ds);
      addEdge(ds, cs);
    }
  }

  if (!steps.size) return [];

  for (const [u, v] of dependencies) {
    if (buildStep.has(v) && buildStep.has(u)) {
      addEdge(buildStep.get(v)!, buildStep.get(u)!);
    }
    if (destroyStep.has(u) && destroyStep.has(v)) {
      addEdge(destroyStep.get(v)!, destroyStep.get(u)!);
    }
  }

  const indeg = new Map<string, number>();
  const adj = new Map<string, string[]>();
  for (const s of steps) {
    indeg.set(s, 0);
    adj.set(s, []);
  }
  for (const [src, dst] of edges) {
    adj.get(src)!.push(dst);
    indeg.set(dst, indeg.get(dst)! + 1);
  }

  const ready = [...indeg.entries()].filter(([, d]) => d === 0).map(([s]) => s).sort();
  const order: string[] = [];
  while (ready.length) {
    const cur = ready.shift()!;
    order.push(cur);
    let added = false;
    for (const nxt of adj.get(cur)!) {
      const nd = indeg.get(nxt)! - 1;
      indeg.set(nxt, nd);
      if (nd === 0) {
        ready.push(nxt);
        added = true;
      }
    }
    if (added) ready.sort();
  }

  return order.length === steps.size ? order : [];
}
""",
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing IaC policy-gate evaluator is pre-loaded in the editor, but it lets stateful prod replacements slip through while wrongly blocking staging destroys and exact-threshold plans. "
                "Read the code, run Sample Tests, diagnose the policy bugs aloud, and fix the gate."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载一份基础设施变更策略门禁脚本，但它会放行生产环境有状态资源的 replace 操作，却误拦测试环境的销毁以及刚好满足比例阈值的变更计划。"
                "请阅读代码、运行示例测试，口头诊断策略校验缺陷并完成修复。"
            ),
            "debug_bugs_rubric": [
                "Only checks act == 'destroy' (ignoring 'replace') for STATEFUL_DESTROY_BLOCKED and MAX_DESTROY_EXCEEDED even though 'replace' also tears down the existing instance.",
                "Omits checking whether res.env is in protected_envs, blocking stateful destroys in non-protected environments such as staging.",
                "Uses inclusive >= instead of strict > for REPLACE_RATIO_EXCEEDED (replace * 100 >= max_replace_pct * total), falsely rejecting exact-boundary plans.",
            ],
            "debug_starter_code": {
                "python": r"""def evaluate_policy_gate(
    resources: list[dict],
    actions: dict[str, str],
    policy: dict,
) -> dict:
    summary = {
        "total": len(resources),
        "create": 0,
        "update_in_place": 0,
        "replace": 0,
        "destroy": 0,
        "no_op": 0,
    }
    block_stateful = bool(policy.get("block_stateful_destroy", False))
    blocked_resources: list[str] = []

    for res in resources:
        rid = res["id"]
        act = actions.get(rid, "no_op")
        if act in summary:
            summary[act] += 1
        if block_stateful and res.get("stateful") and act == "destroy":
            blocked_resources.append(rid)

    violations: list[str] = []
    if blocked_resources:
        violations.append("STATEFUL_DESTROY_BLOCKED")
    if summary["total"] > 0 and summary["replace"] * 100 >= policy["max_replace_pct"] * summary["total"]:
        violations.append("REPLACE_RATIO_EXCEEDED")
    if summary["destroy"] > policy["max_destroy_count"]:
        violations.append("MAX_DESTROY_EXCEEDED")

    violations.sort()
    blocked_resources.sort()
    return {
        "approved": len(violations) == 0,
        "violations": violations,
        "blocked_resources": blocked_resources,
        "summary": summary,
    }
""",
                "javascript": r"""function evaluatePolicyGate(resources, actions, policy) {
  const summary = {
    total: resources.length,
    create: 0,
    update_in_place: 0,
    replace: 0,
    destroy: 0,
    no_op: 0,
  };
  const blockStateful = Boolean(policy.block_stateful_destroy);
  const blockedResources = [];

  for (const res of resources) {
    const act = Object.prototype.hasOwnProperty.call(actions, res.id) ? actions[res.id] : "no_op";
    if (Object.prototype.hasOwnProperty.call(summary, act)) {
      summary[act] += 1;
    }
    if (blockStateful && res.stateful && act === "destroy") {
      blockedResources.push(res.id);
    }
  }

  const violations = [];
  if (blockedResources.length) violations.push("STATEFUL_DESTROY_BLOCKED");
  if (summary.total > 0 && summary.replace * 100 >= policy.max_replace_pct * summary.total) {
    violations.push("REPLACE_RATIO_EXCEEDED");
  }
  if (summary.destroy > policy.max_destroy_count) {
    violations.push("MAX_DESTROY_EXCEEDED");
  }

  violations.sort();
  blockedResources.sort();
  return {
    approved: violations.length === 0,
    violations,
    blocked_resources: blockedResources,
    summary,
  };
}
""",
                "typescript": r"""function evaluatePolicyGate(
  resources: Array<{ id: string; type: string; stateful: boolean; env: string }>,
  actions: Record<string, string>,
  policy: {
    block_stateful_destroy: boolean;
    protected_envs: string[];
    max_replace_pct: number;
    max_destroy_count: number;
  }
): {
  approved: boolean;
  violations: string[];
  blocked_resources: string[];
  summary: {
    total: number;
    create: number;
    update_in_place: number;
    replace: number;
    destroy: number;
    no_op: number;
  };
} {
  const summary: Record<string, number> = {
    total: resources.length,
    create: 0,
    update_in_place: 0,
    replace: 0,
    destroy: 0,
    no_op: 0,
  };
  const blockStateful = Boolean(policy.block_stateful_destroy);
  const blockedResources: string[] = [];

  for (const res of resources) {
    const act = Object.prototype.hasOwnProperty.call(actions, res.id) ? actions[res.id] : "no_op";
    if (Object.prototype.hasOwnProperty.call(summary, act)) {
      summary[act] += 1;
    }
    if (blockStateful && res.stateful && act === "destroy") {
      blockedResources.push(res.id);
    }
  }

  const violations: string[] = [];
  if (blockedResources.length) violations.push("STATEFUL_DESTROY_BLOCKED");
  if (summary.total > 0 && summary.replace * 100 >= policy.max_replace_pct * summary.total) {
    violations.push("REPLACE_RATIO_EXCEEDED");
  }
  if (summary.destroy > policy.max_destroy_count) {
    violations.push("MAX_DESTROY_EXCEEDED");
  }

  violations.sort();
  blockedResources.sort();
  return {
    approved: violations.length === 0,
    violations,
    blocked_resources: blockedResources,
    summary: {
      total: summary.total,
      create: summary.create,
      update_in_place: summary.update_in_place,
      replace: summary.replace,
      destroy: summary.destroy,
      no_op: summary.no_op,
    },
  };
}
""",
            },
        },
    },
}
