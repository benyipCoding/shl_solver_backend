"""Debug & Modify starter-code variants for all 14 Frontend Karat seed question sets."""
from __future__ import annotations

from typing import Any

DEBUG_VARIANTS_FRONTEND: dict[str, dict[int, dict[str, Any]]] = {
    # =========================================================================
    # 1. frontend-async-pool-mid
    # =========================================================================
    "frontend-async-pool-mid": {
        1: {
            "debug_task_note_en": (
                "A colleague's draft of `runWithConcurrency` is pre-loaded in the editor, "
                "but it has subtle async worker-pool and result-ordering flaws. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the implementation."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `runWithConcurrency` 实现，但其中存在并发控制与结果排序相关的隐蔽缺陷。"
                "请先阅读代码并运行 Sample Tests，口头分析根本原因后修复并完善实现。"
            ),
            "debug_bugs_rubric": [
                "Results are appended with `results.push(...)` in completion order instead of assigning `results[idx]`, scrambling output order when later tasks resolve faster.",
                "Worker spawn loop uses `i <= workerCount` (off-by-one), launching `limit + 1` concurrent workers and violating the concurrency cap.",
                "Does not clamp `limit` with `Math.max(1, limit)` before computing `workerCount`.",
            ],
            "debug_starter_code": {
                "javascript": """async function runWithConcurrency(tasks, limit) {
  if (!tasks || tasks.length === 0) return [];
  const results = [];
  let nextIndex = 0;
  const workerCount = Math.min(limit, tasks.length);

  async function worker() {
    while (nextIndex < tasks.length) {
      const idx = nextIndex++;
      const value = await tasks[idx]();
      results.push(value);
    }
  }

  const workers = [];
  for (let i = 0; i <= workerCount; i++) {
    workers.push(worker());
  }
  await Promise.all(workers);
  return results;
}""",
                "typescript": """async function runWithConcurrency<T>(tasks: Array<() => Promise<T>>, limit: number): Promise<T[]> {
  if (!tasks || tasks.length === 0) return [];
  const results: T[] = [];
  let nextIndex = 0;
  const workerCount = Math.min(limit, tasks.length);

  async function worker(): Promise<void> {
    while (nextIndex < tasks.length) {
      const idx = nextIndex++;
      const value = await tasks[idx]();
      results.push(value);
    }
  }

  const workers: Promise<void>[] = [];
  for (let i = 0; i <= workerCount; i++) {
    workers.push(worker());
  }
  await Promise.all(workers);
  return results;
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing colleague implementation of `runWithRetry` is pre-loaded in the editor, "
                "but its retry counter, error serialization, and result placement contain bugs. "
                "Inspect the logic, run Sample Tests, explain each root cause aloud, and patch the code."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `runWithRetry` 实现，但其在重试次数边界、错误信息提取与结果索引上存在缺陷。"
                "请阅读代码并运行 Sample Tests，口头定位根因后再进行修复。"
            ),
            "debug_bugs_rubric": [
                "Retry loop uses `while (attempts < maxRetries)` instead of `attempts <= maxRetries`, running only `maxRetries` total calls instead of `1 + maxRetries`.",
                "Formats rejected `reason` with `String(lastErr)` instead of extracting `lastErr.message`, producing `'Error: boom'` rather than `'boom'`.",
                "Pushes settled descriptors via `results.push(...)` instead of writing to `results[idx]`, breaking original task ordering under varying latencies.",
            ],
            "debug_starter_code": {
                "javascript": """async function runWithRetry(tasks, limit, maxRetries) {
  if (!tasks || tasks.length === 0) return [];
  const results = [];
  let nextIndex = 0;
  const workerCount = Math.min(Math.max(1, limit), tasks.length);

  async function runOne(fn) {
    let attempts = 0;
    let lastErr;
    while (attempts < maxRetries) {
      attempts++;
      try {
        const value = await fn();
        return { status: "fulfilled", value, attempts };
      } catch (err) {
        lastErr = err;
      }
    }
    return {
      status: "rejected",
      reason: String(lastErr),
      attempts,
    };
  }

  async function worker() {
    while (nextIndex < tasks.length) {
      const idx = nextIndex++;
      results.push(await runOne(tasks[idx]));
    }
  }

  await Promise.all(Array.from({ length: workerCount }, () => worker()));
  return results;
}""",
                "typescript": """async function runWithRetry<T>(tasks: Array<() => Promise<T>>, limit: number, maxRetries: number): Promise<any[]> {
  if (!tasks || tasks.length === 0) return [];
  const results: any[] = [];
  let nextIndex = 0;
  const workerCount = Math.min(Math.max(1, limit), tasks.length);

  async function runOne(fn: () => Promise<T>) {
    let attempts = 0;
    let lastErr: any;
    while (attempts < maxRetries) {
      attempts++;
      try {
        const value = await fn();
        return { status: "fulfilled", value, attempts };
      } catch (err) {
        lastErr = err;
      }
    }
    return {
      status: "rejected",
      reason: String(lastErr),
      attempts,
    };
  }

  async function worker(): Promise<void> {
    while (nextIndex < tasks.length) {
      const idx = nextIndex++;
      results.push(await runOne(tasks[idx]));
    }
  }

  await Promise.all(Array.from({ length: workerCount }, () => worker()));
  return results;
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's `createRequestClient` implementation is pre-loaded in the editor, "
                "but its TTL cache expiration and in-flight promise lifecycle have subtle defects. "
                "Read the code, run Sample Tests, talk through the failure modes, and fix the client."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事实现的 `createRequestClient`，但其在缓存 TTL 过期判断与在途请求清理上存在隐蔽问题。"
                "请先阅读代码并运行 Sample Tests，口头诊断问题根因后再修改修复。"
            ),
            "debug_bugs_rubric": [
                "TTL check mistakenly multiplies `ttlMs` by 1000 (treating ms as seconds) and uses `<=` instead of strict `< ttlMs`, returning stale cached entries past expiry.",
                "Records `cachedAt: now` from request-start instead of calling `nowFn()` when the fetch resolves.",
                "Forgets to call `inFlight.delete(key)` in a `.catch(...)` handler, leaving rejected keys permanently stuck in the `inFlight` map.",
            ],
            "debug_starter_code": {
                "javascript": """function createRequestClient(fetcher, ttlMs, nowFn = Date.now) {
  const cache = new Map();
  const inFlight = new Map();

  function get(key) {
    const now = nowFn();
    const cached = cache.get(key);
    if (cached && now - cached.cachedAt <= ttlMs * 1000) {
      return Promise.resolve(cached.value);
    }
    if (inFlight.has(key)) {
      return inFlight.get(key);
    }
    const promise = Promise.resolve()
      .then(() => fetcher(key))
      .then((value) => {
        cache.set(key, { value, cachedAt: now });
        inFlight.delete(key);
        return value;
      });
    inFlight.set(key, promise);
    return promise;
  }

  return { get };
}""",
                "typescript": """function createRequestClient<T>(fetcher: (key: string) => Promise<T>, ttlMs: number, nowFn: () => number = Date.now) {
  const cache = new Map<string, { value: T; cachedAt: number }>();
  const inFlight = new Map<string, Promise<T>>();

  function get(key: string): Promise<T> {
    const now = nowFn();
    const cached = cache.get(key);
    if (cached && now - cached.cachedAt <= ttlMs * 1000) {
      return Promise.resolve(cached.value);
    }
    if (inFlight.has(key)) {
      return inFlight.get(key)!;
    }
    const promise = Promise.resolve()
      .then(() => fetcher(key))
      .then((value) => {
        cache.set(key, { value, cachedAt: now });
        inFlight.delete(key);
        return value;
      });
    inFlight.set(key, promise);
    return promise;
  }

  return { get };
}""",
            },
        },
    },

    # =========================================================================
    # 2. frontend-event-store-junior
    # =========================================================================
    "frontend-event-store-junior": {
        1: {
            "debug_task_note_en": (
                "A colleague's `createEventBus` implementation is pre-loaded in the editor, "
                "but listeners are occasionally skipped during `emit` and `once` subscriptions misbehave. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the event bus."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `createEventBus`，但在 `emit` 派发期间存在监听器被跳过以及 `once` 退订异常的问题。"
                "请阅读代码并运行 Sample Tests，口头说明根因后修复实现。"
            ),
            "debug_bugs_rubric": [
                "`emit` iterates directly over the live listener array instead of iterating over a copy (`arr.slice()`), so unsubscribing inside a callback shifts indices and skips the following listener.",
                "`once` invokes `fn(payload)` before calling `off()` and does not return the unsubscribe handle, preventing pre-emit cancellation and risking re-entrant double firing.",
            ],
            "debug_starter_code": {
                "javascript": """function createEventBus() {
  const listeners = new Map();

  function on(event, fn) {
    if (!listeners.has(event)) listeners.set(event, []);
    const list = listeners.get(event);
    const entry = { fn };
    list.push(entry);
    return () => {
      const arr = listeners.get(event);
      if (!arr) return;
      const idx = arr.indexOf(entry);
      if (idx !== -1) arr.splice(idx, 1);
    };
  }

  function once(event, fn) {
    let off = () => {};
    const wrapper = (payload) => {
      fn(payload);
      off();
    };
    off = on(event, wrapper);
  }

  function emit(event, payload) {
    const arr = listeners.get(event);
    if (!arr) return;
    for (const entry of arr) {
      entry.fn(payload);
    }
  }

  return { on, once, emit };
}""",
                "typescript": """function createEventBus() {
  const listeners = new Map<string, Array<{ fn: (payload?: any) => void }>>();

  function on(event: string, fn: (payload?: any) => void) {
    if (!listeners.has(event)) listeners.set(event, []);
    const list = listeners.get(event)!;
    const entry = { fn };
    list.push(entry);
    return () => {
      const arr = listeners.get(event);
      if (!arr) return;
      const idx = arr.indexOf(entry);
      if (idx !== -1) arr.splice(idx, 1);
    };
  }

  function once(event: string, fn: (payload?: any) => void) {
    let off = () => {};
    const wrapper = (payload?: any) => {
      fn(payload);
      off();
    };
    off = on(event, wrapper);
  }

  function emit(event: string, payload?: any) {
    const arr = listeners.get(event);
    if (!arr) return;
    for (const entry of arr) {
      entry.fn(payload);
    }
  }

  return { on, once, emit };
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "A colleague's `createPriorityBus` is pre-loaded in the editor, "
                "but wildcard topic matching and handler priority ordering are broken. "
                "Inspect the implementation, run Sample Tests, explain the bugs aloud, and fix them."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `createPriorityBus`，但通配符主题匹配和优先级派发顺序存在缺陷。"
                "请检查代码并运行 Sample Tests，口头分析根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Comparator sorts priorities ascending (`a.priority - b.priority`) instead of descending (`b.priority - a.priority`), executing lower-priority listeners first.",
                "Wildcard matching slices `pattern.slice(0, -2)` (dropping the dot), causing `'cart.*'` to falsely match `'cart'` and `'cart2.add'` instead of requiring the `'cart.'` prefix.",
            ],
            "debug_starter_code": {
                "javascript": """function createPriorityBus() {
  const subs = [];
  let seq = 0;

  function matches(pattern, topic) {
    if (pattern === "*") return true;
    if (pattern.endsWith(".*")) {
      const prefix = pattern.slice(0, -2);
      return topic.startsWith(prefix);
    }
    return pattern === topic;
  }

  function on(pattern, fn, priority = 0) {
    const entry = { pattern, fn, priority, order: seq++ };
    subs.push(entry);
    return () => {
      const idx = subs.indexOf(entry);
      if (idx !== -1) subs.splice(idx, 1);
    };
  }

  function emit(topic, payload) {
    const matched = subs
      .filter((s) => matches(s.pattern, topic))
      .sort((a, b) => a.priority - b.priority || a.order - b.order);
    for (const s of matched) {
      s.fn(payload, topic);
    }
  }

  return { on, emit };
}""",
                "typescript": """function createPriorityBus() {
  const subs: Array<{ pattern: string; fn: (payload?: any, topic?: string) => void; priority: number; order: number }> = [];
  let seq = 0;

  function matches(pattern: string, topic: string): boolean {
    if (pattern === "*") return true;
    if (pattern.endsWith(".*")) {
      const prefix = pattern.slice(0, -2);
      return topic.startsWith(prefix);
    }
    return pattern === topic;
  }

  function on(pattern: string, fn: (payload?: any, topic?: string) => void, priority = 0) {
    const entry = { pattern, fn, priority, order: seq++ };
    subs.push(entry);
    return () => {
      const idx = subs.indexOf(entry);
      if (idx !== -1) subs.splice(idx, 1);
    };
  }

  function emit(topic: string, payload?: any) {
    const matched = subs
      .filter((s) => matches(s.pattern, topic))
      .sort((a, b) => a.priority - b.priority || a.order - b.order);
    for (const s of matched) {
      s.fn(payload, topic);
    }
  }

  return { on, emit };
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "An existing `createStore` implementation is pre-loaded in the editor, "
                "but selector subscribers are over-firing on unrelated state changes and handling re-entrant updates unsafely. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the store."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `createStore`，但选择器订阅会在无关状态变更时误触发，且状态通知顺序存在隐患。"
                "请阅读代码并运行 Sample Tests，口头说明根因后修复实现。"
            ),
            "debug_bugs_rubric": [
                "`setState` compares `sub.prevSlice !== nextSlice` by reference instead of shallow-comparing object/array slices, causing selectors returning fresh objects to notify on unrelated key updates.",
                "Updates `sub.prevSlice` after invoking `sub.listener` and iterates over the live `subs` array without snapshotting, risking stale `prevSlice` or skipped subscribers on re-entrant updates.",
            ],
            "debug_starter_code": {
                "javascript": """function createStore(initialState) {
  let state = initialState;
  const subs = [];

  function getState() {
    return state;
  }

  function setState(updater) {
    const next = typeof updater === "function" ? updater(state) : { ...state, ...updater };
    state = next;
    for (const sub of subs) {
      const nextSlice = sub.selector(state);
      if (sub.prevSlice !== nextSlice) {
        const prev = sub.prevSlice;
        sub.listener(nextSlice, prev);
        sub.prevSlice = nextSlice;
      }
    }
  }

  function subscribeSelector(selector, listener) {
    const sub = { selector, listener, prevSlice: selector(state) };
    subs.push(sub);
    return () => {
      const idx = subs.indexOf(sub);
      if (idx !== -1) subs.splice(idx, 1);
    };
  }

  return { getState, setState, subscribeSelector };
}""",
                "typescript": """function createStore<S extends Record<string, any>>(initialState: S) {
  let state: S = initialState;
  const subs: Array<{ selector: (s: S) => any; listener: (n: any, p: any) => void; prevSlice: any }> = [];

  function getState(): S {
    return state;
  }

  function setState(updater: Partial<S> | ((prev: S) => S)) {
    state = typeof updater === "function" ? updater(state) : { ...state, ...updater };
    for (const sub of subs) {
      const nextSlice = sub.selector(state);
      if (sub.prevSlice !== nextSlice) {
        const prev = sub.prevSlice;
        sub.listener(nextSlice, prev);
        sub.prevSlice = nextSlice;
      }
    }
  }

  function subscribeSelector<T>(selector: (s: S) => T, listener: (next: T, prev: T) => void) {
    const sub = { selector, listener, prevSlice: selector(state) };
    subs.push(sub);
    return () => {
      const idx = subs.indexOf(sub);
      if (idx !== -1) subs.splice(idx, 1);
    };
  }

  return { getState, setState, subscribeSelector };
}""",
            },
        },
    },

    # =========================================================================
    # 3. frontend-vdom-tree-senior
    # =========================================================================
    "frontend-vdom-tree-senior": {
        1: {
            "debug_task_note_en": (
                "A colleague's `queryTree` implementation is pre-loaded in the editor, "
                "but compound class matching and traversal order contain subtle bugs. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the selector engine."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `queryTree` 实现，但在复合类选择器匹配与树遍历顺序上存在细微缺陷。"
                "请先阅读代码并运行 Sample Tests，口头说明根因后修复实现。"
            ),
            "debug_bugs_rubric": [
                "Checks `classes.some(...)` instead of `classes.every(...)`, matching nodes that only contain one of the classes in a compound selector like `'button.btn.primary'`.",
                "Records `node.id` after recursing into children (post-order) instead of before recursing (pre-order DFS).",
            ],
            "debug_starter_code": {
                "javascript": r"""function queryTree(root, selector) {
  if (!root || !selector) return [];
  const tagMatch = selector.match(/^[a-zA-Z0-9_-]+/);
  const tag = tagMatch ? tagMatch[0] : null;
  const idMatch = selector.match(/#([a-zA-Z0-9_-]+)/);
  const targetId = idMatch ? idMatch[1] : null;
  const classes = [...selector.matchAll(/\.([a-zA-Z0-9_-]+)/g)].map((m) => m[1]);

  const result = [];
  function dfs(node) {
    if (!node) return;
    for (const child of node.children || []) dfs(child);
    const nodeClasses = new Set(node.classes || []);
    const okTag = !tag || node.tag === tag;
    const okId = !targetId || node.id === targetId;
    const okClasses = classes.length === 0 || classes.some((c) => nodeClasses.has(c));
    if (okTag && okId && okClasses) result.push(node.id);
  }
  dfs(root);
  return result;
}""",
                "typescript": r"""function queryTree(root: any, selector: string): string[] {
  if (!root || !selector) return [];
  const tagMatch = selector.match(/^[a-zA-Z0-9_-]+/);
  const tag = tagMatch ? tagMatch[0] : null;
  const idMatch = selector.match(/#([a-zA-Z0-9_-]+)/);
  const targetId = idMatch ? idMatch[1] : null;
  const classes = [...selector.matchAll(/\.([a-zA-Z0-9_-]+)/g)].map((m) => m[1]);

  const result: string[] = [];
  function dfs(node: any) {
    if (!node) return;
    for (const child of node.children || []) dfs(child);
    const nodeClasses = new Set<string>(node.classes || []);
    const okTag = !tag || node.tag === tag;
    const okId = !targetId || node.id === targetId;
    const okClasses = classes.length === 0 || classes.some((c) => nodeClasses.has(c));
    if (okTag && okId && okClasses) result.push(node.id);
  }
  dfs(root);
  return result;
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing `diffTrees` implementation is pre-loaded in the editor, "
                "but prop removals and tag replacements emit incorrect or redundant patches. "
                "Inspect the diffing logic, run Sample Tests, diagnose the issues aloud, and fix the code."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事实现的 `diffTrees`，但属性删除和节点标签替换会产生遗漏或多余的 patch。"
                "请检查代码并运行 Sample Tests，口头分析问题根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Does not `return` after emitting a `REPLACE` patch when `prev.tag !== next.tag`, causing redundant `TEXT`/`PROPS`/child patches to be generated for the replaced subtree.",
                "Only iterates `Object.keys(nextProps)` when computing prop diffs, failing to emit `null` entries for props removed from `prevProps`.",
            ],
            "debug_starter_code": {
                "javascript": """function diffTrees(prevNode, nextNode) {
  const patches = [];
  function walk(prev, next, path) {
    if (!prev && next) {
      patches.push({ op: "INSERT", path, node: next });
      return;
    }
    if (prev && !next) {
      patches.push({ op: "REMOVE", path });
      return;
    }
    if (!prev && !next) return;
    if (prev.tag !== next.tag) {
      patches.push({ op: "REPLACE", path, node: next });
    }
    const prevProps = prev.props || {};
    const nextProps = next.props || {};
    const changes = {};
    for (const k of Object.keys(nextProps).sort()) {
      if (prevProps[k] !== nextProps[k]) {
        changes[k] = nextProps[k];
      }
    }
    if (Object.keys(changes).length > 0) {
      patches.push({ op: "PROPS", path, changes });
    }
    if ((prev.text ?? "") !== (next.text ?? "")) {
      patches.push({ op: "TEXT", path, value: next.text ?? "" });
    }
    const pc = prev.children || [];
    const nc = next.children || [];
    const maxLen = Math.max(pc.length, nc.length);
    for (let i = 0; i < maxLen; i++) {
      walk(pc[i], nc[i], [...path, i]);
    }
  }
  walk(prevNode, nextNode, []);
  return patches;
}""",
                "typescript": """function diffTrees(prevNode: any, nextNode: any): any[] {
  const patches: any[] = [];
  function walk(prev: any, next: any, path: number[]) {
    if (!prev && next) {
      patches.push({ op: "INSERT", path, node: next });
      return;
    }
    if (prev && !next) {
      patches.push({ op: "REMOVE", path });
      return;
    }
    if (!prev && !next) return;
    if (prev.tag !== next.tag) {
      patches.push({ op: "REPLACE", path, node: next });
    }
    const prevProps = prev.props || {};
    const nextProps = next.props || {};
    const changes: Record<string, any> = {};
    for (const k of Object.keys(nextProps).sort()) {
      if (prevProps[k] !== nextProps[k]) {
        changes[k] = nextProps[k];
      }
    }
    if (Object.keys(changes).length > 0) {
      patches.push({ op: "PROPS", path, changes });
    }
    if ((prev.text ?? "") !== (next.text ?? "")) {
      patches.push({ op: "TEXT", path, value: next.text ?? "" });
    }
    const pc = prev.children || [];
    const nc = next.children || [];
    const maxLen = Math.max(pc.length, nc.length);
    for (let i = 0; i < maxLen; i++) {
      walk(pc[i], nc[i], [...path, i]);
    }
  }
  walk(prevNode, nextNode, []);
  return patches;
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's `resolveComputedStyles` implementation is pre-loaded in the editor, "
                "but non-inheritable CSS properties leak to descendants and `display: 'none'` subtrees are not pruned properly. "
                "Read the code, run Sample Tests, explain the root causes aloud, and fix the cascade logic."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `resolveComputedStyles`，但非继承样式会泄露到子节点，且 `display: 'none'` 子树未被正确裁剪。"
                "请阅读代码并运行 Sample Tests，口头分析根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Passes the entire `computed` style map to children instead of only inheritable properties (`color`, `fontSize`), leaking non-inheritable styles like `background` downward.",
                "When `own.display === 'none'`, skips adding the node to `result` but still recurses into its children, allowing descendants with `display: 'block'` to appear in the output.",
            ],
            "debug_starter_code": {
                "javascript": """function resolveComputedStyles(root) {
  const result = {};

  function dfs(node, inherited) {
    if (!node) return;
    const own = node.style || {};
    const computed = { ...inherited, ...own };
    if (own.display !== "none") {
      result[node.id] = computed;
    }
    for (const child of node.children || []) {
      dfs(child, computed);
    }
  }

  dfs(root, { color: "black", fontSize: "16px" });
  return result;
}""",
                "typescript": """function resolveComputedStyles(root: any): Record<string, Record<string, string>> {
  const result: Record<string, Record<string, string>> = {};

  function dfs(node: any, inherited: Record<string, string>) {
    if (!node) return;
    const own: Record<string, string> = node.style || {};
    const computed: Record<string, string> = { ...inherited, ...own };
    if (own.display !== "none") {
      result[node.id] = computed;
    }
    for (const child of node.children || []) {
      dfs(child, computed);
    }
  }

  dfs(root, { color: "black", fontSize: "16px" });
  return result;
}""",
            },
        },
    },

    # =========================================================================
    # 4. frontend-search-autocomplete-junior
    # =========================================================================
    "frontend-search-autocomplete-junior": {
        1: {
            "debug_task_note_en": (
                "A colleague's `rankSuggestions` helper is pre-loaded in the editor, "
                "but query normalization and alphabetical tie-breaking have subtle UI ranking flaws. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the ranking logic."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事实现的 `rankSuggestions`，但查询词规范化与同层级字母序排序存在细微缺陷。"
                "请先阅读代码并运行 Sample Tests，口头定位根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Does not `.trim()` `query` before checking emptiness and matching, causing padded queries like `'  ReAcT  '` to miss and whitespace-only queries not to short-circuit.",
                "Tie-breaks within the same match tier using raw case-sensitive `a.item < b.item` instead of case-insensitive `a.lower < b.lower`, sorting uppercase `'Band'` before lowercase `'banana'`.",
            ],
            "debug_starter_code": {
                "javascript": """function rankSuggestions(items, query, limit) {
  const q = String(query || "").toLowerCase();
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
    if (a.item !== b.item) return a.item < b.item ? -1 : 1;
    return 0;
  });

  return matched.slice(0, limit).map((entry) => entry.item);
}""",
                "typescript": """interface RankedItem {
  item: string;
  lower: string;
  tier: number;
}

function rankSuggestions(items: string[], query: string, limit: number): string[] {
  const q = String(query || "").toLowerCase();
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
    if (a.item !== b.item) return a.item < b.item ? -1 : 1;
    return 0;
  });

  return matched.slice(0, limit).map((entry) => entry.item);
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing `highlightMatches` implementation is pre-loaded in the editor, "
                "but highlighted segments corrupt original casing and drop trailing unmatched text. "
                "Read the code, run Sample Tests, diagnose each bug aloud, and repair the segment builder."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `highlightMatches`，但高亮分段会破坏原始大小写，且会丢失尾部未匹配文本或产生空分段。"
                "请阅读代码并运行 Sample Tests，口头说明根因后修复实现。"
            ),
            "debug_bugs_rubric": [
                "Slices `lowerText` instead of original `text` for matched segments, losing the source casing (e.g. `'script'` instead of `'Script'`).",
                "Breaks out of the loop when `idx === -1` without pushing the remaining unmatched tail (`text.slice(cursor)`), dropping trailing text and returning `[]` on non-matches.",
                "Pushes the unmatched prefix unconditionally without checking `idx > cursor`, emitting empty `{ text: '', matched: false }` segments on index-0 or consecutive matches.",
            ],
            "debug_starter_code": {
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
      break;
    }
    segments.push({ text: text.slice(cursor, idx), matched: false });
    segments.push({ text: lowerText.slice(idx, idx + q.length), matched: true });
    cursor = idx + q.length;
  }

  return segments;
}""",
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
      break;
    }
    segments.push({ text: text.slice(cursor, idx), matched: false });
    segments.push({ text: lowerText.slice(idx, idx + q.length), matched: true });
    cursor = idx + q.length;
  }

  return segments;
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's `simulateRecentSearches` implementation is pre-loaded in the editor, "
                "but deduplication, whitespace trimming, and case-insensitive removal have subtle flaws. "
                "Inspect the code, run Sample Tests, explain the issues aloud, and fix the history logic."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `simulateRecentSearches`，但其在去重、空白裁剪以及大小写不敏感移除上存在缺陷。"
                "请阅读代码并运行 Sample Tests，口头分析根因后修复实现。"
            ),
            "debug_bugs_rubric": [
                "Does not `.trim()` `event.query`, leaving leading/trailing spaces in stored entries and failing to ignore whitespace-only queries.",
                "Uses case-sensitive string equality (`item !== cleaned`) for both `'add'` deduplication and `'remove'`, failing to dedup `'react'` against `'React'` or remove `'beta'` when `'Beta'` is stored.",
            ],
            "debug_starter_code": {
                "javascript": """function simulateRecentSearches(events, limit) {
  let history = [];

  for (const event of events) {
    if (event.type === "clear") {
      history = [];
      continue;
    }

    const cleaned = String(event.query || "");
    if (!cleaned) continue;

    if (event.type === "remove") {
      history = history.filter((item) => item !== cleaned);
    } else if (event.type === "add") {
      if (limit <= 0) continue;
      history = history.filter((item) => item !== cleaned);
      history.unshift(cleaned);
      if (history.length > limit) {
        history.length = limit;
      }
    }
  }

  return history;
}""",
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

    const cleaned = String(event.query || "");
    if (!cleaned) continue;

    if (event.type === "remove") {
      history = history.filter((item) => item !== cleaned);
    } else if (event.type === "add") {
      if (limit <= 0) continue;
      history = history.filter((item) => item !== cleaned);
      history.unshift(cleaned);
      if (history.length > limit) {
        history.length = limit;
      }
    }
  }

  return history;
}""",
            },
        },
    },

    # =========================================================================
    # 5. frontend-table-filter-sort-junior
    # =========================================================================
    "frontend-table-filter-sort-junior": {
        1: {
            "debug_task_note_en": (
                "A colleague's `filterTableRows` implementation is pre-loaded in the editor, "
                "but keyword matching across multiple columns and numeric range handling contain bugs. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the filter."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `filterTableRows`，但多列关键词匹配与数值区间过滤中存在隐蔽缺陷。"
                "请先阅读代码并运行 Sample Tests，口头分析根因后再修改修复。"
            ),
            "debug_bugs_rubric": [
                "Uses `fields.every(...)` instead of `fields.some(...)` for keyword matching, requiring the keyword to match every search column instead of any column.",
                "Omits `.trim()` when normalizing `c.keyword`, causing queries with padding like `'  ali '` to fail matching.",
                "Uses truthiness (`if (bound.min)`) instead of explicit null/undefined checks (breaking `min: 0` / `max: 0`) and omits `typeof val === 'number'` before range comparison (letting `null` coerce to `0`).",
            ],
            "debug_starter_code": {
                "javascript": """function filterTableRows(rows, criteria) {
  const c = criteria || {};
  const kw = typeof c.keyword === "string" ? c.keyword.toLowerCase() : "";
  const exactEntries = c.exact ? Object.entries(c.exact) : [];
  const rangeEntries = c.ranges ? Object.entries(c.ranges) : [];

  return rows.filter((row) => {
    if (kw) {
      const fields = Array.isArray(c.searchFields) ? c.searchFields : Object.keys(row);
      const matchedKw = fields.every(
        (field) => typeof row[field] === "string" && row[field].toLowerCase().includes(kw)
      );
      if (!matchedKw) return false;
    }

    for (const [field, expected] of exactEntries) {
      if (row[field] !== expected) return false;
    }

    for (const [field, bound] of rangeEntries) {
      if (!bound) continue;
      const val = row[field];
      if (bound.min && val < bound.min) return false;
      if (bound.max && val > bound.max) return false;
    }

    return true;
  });
}""",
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
  const kw = typeof c.keyword === "string" ? c.keyword.toLowerCase() : "";
  const exactEntries = c.exact ? Object.entries(c.exact) : [];
  const rangeEntries = c.ranges ? Object.entries(c.ranges) : [];

  return rows.filter((row) => {
    if (kw) {
      const fields = Array.isArray(c.searchFields) ? c.searchFields : Object.keys(row);
      const matchedKw = fields.every(
        (field) => typeof row[field] === "string" && row[field].toLowerCase().includes(kw)
      );
      if (!matchedKw) return false;
    }

    for (const [field, expected] of exactEntries) {
      if (row[field] !== expected) return false;
    }

    for (const [field, bound] of rangeEntries) {
      if (!bound) continue;
      const val = row[field];
      if (bound.min && val < bound.min) return false;
      if (bound.max && val > bound.max) return false;
    }

    return true;
  });
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing `sortTableRows` implementation is pre-loaded in the editor, "
                "but descending null-last ordering, numeric comparison, and immutability are broken. "
                "Read the code, run Sample Tests, explain the root causes aloud, and fix the sorter."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `sortTableRows`，但降序空值置后、数值比较方式及原数组不可变性存在问题。"
                "请阅读代码并运行 Sample Tests，口头诊断根因后修复代码。"
            ),
            "debug_bugs_rubric": [
                "Applies the `desc` sign negation to the null/undefined comparison result, pushing null values to the top instead of keeping them last in descending sorts.",
                "Converts all values with `String(a)` and compares lexicographically instead of numerically comparing numbers (`20` sorts before `5`).",
                "Mutates the caller's `rows` array in place via `rows.sort(...)` instead of sorting a shallow copy.",
            ],
            "debug_starter_code": {
                "javascript": """function sortTableRows(rows, sortRules) {
  const rules = sortRules || [];

  const compareValues = (a, b) => {
    const aNull = a === null || a === undefined;
    const bNull = b === null || b === undefined;
    if (aNull && bNull) return 0;
    if (aNull) return 1;
    if (bNull) return -1;

    const sa = String(a);
    const sb = String(b);
    const la = sa.toLowerCase();
    const lb = sb.toLowerCase();
    if (la !== lb) return la < lb ? -1 : 1;
    if (sa !== sb) return sa < sb ? -1 : 1;
    return 0;
  };

  return rows.sort((left, right) => {
    for (const rule of rules) {
      const cmp = compareValues(left[rule.field], right[rule.field]);
      if (cmp !== 0) {
        return rule.dir === "desc" ? -cmp : cmp;
      }
    }
    return 0;
  });
}""",
                "typescript": """interface SortRule {
  field: string;
  dir: "asc" | "desc";
}

function sortTableRows(
  rows: Record<string, any>[],
  sortRules: SortRule[]
): Record<string, any>[] {
  const rules = sortRules || [];

  const compareValues = (a: any, b: any): number => {
    const aNull = a === null || a === undefined;
    const bNull = b === null || b === undefined;
    if (aNull && bNull) return 0;
    if (aNull) return 1;
    if (bNull) return -1;

    const sa = String(a);
    const sb = String(b);
    const la = sa.toLowerCase();
    const lb = sb.toLowerCase();
    if (la !== lb) return la < lb ? -1 : 1;
    if (sa !== sb) return sa < sb ? -1 : 1;
    return 0;
  };

  return rows.sort((left, right) => {
    for (const rule of rules) {
      const cmp = compareValues(left[rule.field], right[rule.field]);
      if (cmp !== 0) {
        return rule.dir === "desc" ? -cmp : cmp;
      }
    }
    return 0;
  });
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's `buildPaginationTokens` function is pre-loaded in the editor, "
                "but page sorting, single-page gap collapsing, and `currentPage` bounds are buggy. "
                "Inspect the implementation, run Sample Tests, diagnose the bugs aloud, and fix them."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `buildPaginationTokens`，但页码排序、单页间隔省略号处理及当前页边界裁剪存在缺陷。"
                "请阅读代码并运行 Sample Tests，口头分析根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Calls `Array.from(pageSet).sort()` without a numeric comparator `(a, b) => a - b`, sorting page `10` lexicographically right after `1`.",
                "Emits `'...'` whenever `page - prev > 1` instead of filling single-page gaps (`page - prev === 2`) with `prev + 1`.",
                "Does not clamp `currentPage` into `[1, totalPages]`, producing broken windows for out-of-range page numbers.",
            ],
            "debug_starter_code": {
                "javascript": """function buildPaginationTokens(currentPage, totalPages, siblingCount) {
  if (totalPages <= 0) return [];

  const curr = currentPage;
  const siblings = Math.max(0, siblingCount);

  const pageSet = new Set([1, totalPages]);
  const start = Math.max(1, curr - siblings);
  const end = Math.min(totalPages, curr + siblings);
  for (let p = start; p <= end; p++) {
    pageSet.add(p);
  }

  const sortedPages = Array.from(pageSet).sort();
  const tokens = [];

  for (let i = 0; i < sortedPages.length; i++) {
    const page = sortedPages[i];
    if (i > 0 && page - sortedPages[i - 1] > 1) {
      tokens.push("...");
    }
    tokens.push(page);
  }

  return tokens;
}""",
                "typescript": """type PaginationToken = number | "...";

function buildPaginationTokens(
  currentPage: number,
  totalPages: number,
  siblingCount: number
): PaginationToken[] {
  if (totalPages <= 0) return [];

  const curr = currentPage;
  const siblings = Math.max(0, siblingCount);

  const pageSet = new Set<number>([1, totalPages]);
  const start = Math.max(1, curr - siblings);
  const end = Math.min(totalPages, curr + siblings);
  for (let p = start; p <= end; p++) {
    pageSet.add(p);
  }

  const sortedPages = Array.from(pageSet).sort();
  const tokens: PaginationToken[] = [];

  for (let i = 0; i < sortedPages.length; i++) {
    const page = sortedPages[i];
    if (i > 0 && page - sortedPages[i - 1] > 1) {
      tokens.push("...");
    }
    tokens.push(page);
  }

  return tokens;
}""",
            },
        },
    },

    # =========================================================================
    # 6. frontend-notification-toast-junior
    # =========================================================================
    "frontend-notification-toast-junior": {
        1: {
            "debug_task_note_en": (
                "A colleague's `simulateToastQueue` implementation is pre-loaded in the editor, "
                "but pinned toast eviction, `clear` semantics, and duplicate-ID ordering have bugs. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the queue."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `simulateToastQueue`，但置顶通知淘汰规则、`clear` 行为和重复 ID 检查顺序存在缺陷。"
                "请先阅读代码并运行 Sample Tests，口头说明根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Evicts `queue.shift()` unconditionally when full instead of finding the oldest non-pinned toast (and rejecting the push if all slots are pinned).",
                "`clear` always empties the entire queue instead of preserving pinned toasts unless `event.includePinned === true`.",
                "Evicts before checking whether `event.id` already exists in the queue, so a duplicate push on a full queue mistakenly evicts an active toast.",
            ],
            "debug_starter_code": {
                "javascript": """function simulateToastQueue(events, maxVisible) {
  let queue = [];

  for (const event of events) {
    if (event.action === "push") {
      if (maxVisible <= 0) continue;
      if (queue.length >= maxVisible) {
        queue.shift();
      }
      if (queue.some((t) => t.id === event.id)) continue;
      queue.push({ id: event.id, pinned: Boolean(event.pinned) });
    } else if (event.action === "dismiss") {
      queue = queue.filter((t) => t.id !== event.id);
    } else if (event.action === "clear") {
      queue = [];
    }
  }

  return queue.map((t) => t.id);
}""",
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
      if (queue.length >= maxVisible) {
        queue.shift();
      }
      if (queue.some((t) => t.id === event.id)) continue;
      queue.push({ id: event.id, pinned: Boolean(event.pinned) });
    } else if (event.action === "dismiss") {
      queue = queue.filter((t) => t.id !== event.id);
    } else if (event.action === "clear") {
      queue = [];
    }
  }

  return queue.map((t) => t.id);
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing `collapseDuplicateToasts` implementation is pre-loaded in the editor, "
                "but duplicate matching, recency promotion, and `pinned` upgrades have subtle flaws. "
                "Inspect the code, run Sample Tests, explain each bug aloud, and fix the implementation."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事实现的 `collapseDuplicateToasts`，但在重复消息判定、折叠后移至队尾以及 `pinned` 状态升级上存在漏洞。"
                "请阅读代码并运行 Sample Tests，口头分析根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Matches duplicates only by `t.message === event.message` without checking `t.type === event.type`, incorrectly collapsing different toast severities.",
                "Increments `existing.count` in place without moving the collapsed toast to the newest end of the queue, leaving it exposed to premature eviction.",
                "Does not upgrade `existing.pinned = existing.pinned || Boolean(event.pinned)` when a duplicate push arrives with `pinned: true`.",
            ],
            "debug_starter_code": {
                "javascript": """function collapseDuplicateToasts(events, maxVisible) {
  let queue = [];

  for (const event of events) {
    if (event.action === "push") {
      if (maxVisible <= 0) continue;

      const dupIdx = queue.findIndex((t) => t.message === event.message);
      if (dupIdx !== -1) {
        queue[dupIdx].count += 1;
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
}""",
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

      const dupIdx = queue.findIndex((t) => t.message === event.message);
      if (dupIdx !== -1) {
        queue[dupIdx].count += 1;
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
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's `getActiveToastsAt` timer engine is pre-loaded in the editor, "
                "but event ordering relative to clock advancement, exact expiry, and future events are mishandled. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the timer logic."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `getActiveToastsAt` 计时器逻辑，但事件应用与时间推进的先后顺序、到期边界及未来事件截断存在问题。"
                "请阅读代码并运行 Sample Tests，口头说明根因后修复实现。"
            ),
            "debug_bugs_rubric": [
                "Applies each event (`hover_start`, `hover_end`, `push`) BEFORE calling `advanceTo(event.at)`, freezing the preceding interval on `hover_start` and letting `hover_start` rescue an already-expired toast.",
                "Retains toasts with `toast.remainingMs >= 0` instead of strictly `> 0`, failing to expire toasts at exact TTL completion.",
                "Does not stop processing events with `event.at > queryTime`, applying future events beyond the query timestamp.",
            ],
            "debug_starter_code": {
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
      active = active.filter((toast) => toast.remainingMs >= 0);
    }
    currentTime = nextTime;
  };

  for (const event of events) {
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

    advanceTo(event.at);
  }

  advanceTo(queryTime);
  return active;
}""",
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
      active = active.filter((toast) => toast.remainingMs >= 0);
    }
    currentTime = nextTime;
  };

  for (const event of events) {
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

    advanceTo(event.at);
  }

  advanceTo(queryTime);
  return active;
}""",
            },
        },
    },

    # =========================================================================
    # 7. frontend-tree-menu-junior
    # =========================================================================
    "frontend-tree-menu-junior": {
        1: {
            "debug_task_note_en": (
                "A colleague's `findBreadcrumbPath` DFS helper is pre-loaded in the editor, "
                "but unrelated sibling nodes leak into the breadcrumb trail and extra node fields are returned. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the traversal."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `findBreadcrumbPath` 递归实现，但搜索失败的兄弟节点会残留在路径中，且返回项包含多余字段。"
                "请先阅读代码并运行 Sample Tests，口头说明根因后修复实现。"
            ),
            "debug_bugs_rubric": [
                "Never pops (`path.pop()`) when a subtree search returns `false`, leaking previously visited sibling nodes into the final breadcrumb array.",
                "Pushes the raw `node` object (including `children`) instead of `{ id: node.id, label: node.label }`.",
            ],
            "debug_starter_code": {
                "javascript": """function findBreadcrumbPath(tree, targetId) {
  const path = [];

  const dfs = (nodes) => {
    for (const node of nodes || []) {
      path.push(node);
      if (node.id === targetId) return true;
      if (node.children && node.children.length > 0 && dfs(node.children)) {
        return true;
      }
    }
    return false;
  };

  return dfs(tree) ? path : [];
}""",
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
      path.push(node);
      if (node.id === targetId) return true;
      if (node.children && node.children.length > 0 && dfs(node.children)) {
        return true;
      }
    }
    return false;
  };

  return dfs(tree) ? path : [];
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing `pruneMenuByPermissions` implementation is pre-loaded in the editor, "
                "but empty folders remain after pruning and unauthorized parent folders leak public children. "
                "Inspect the recursion, run Sample Tests, diagnose the bugs aloud, and fix the pruning logic."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事实现的 `pruneMenuByPermissions`，但子项全部被裁掉的空文件夹未被清理，且无权限父目录会泄露其公开子节点。"
                "请检查代码并运行 Sample Tests，口头定位根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Checks empty folders against raw `node.children` BEFORE recursing instead of checking `prunedChildren.length === 0` post-order, leaving newly empty and nested empty folders behind.",
                "Only enforces `requiredPermission` on non-folder leaf nodes (`!node.isFolder`), allowing an unauthorized parent folder and its public children to survive.",
            ],
            "debug_starter_code": {
                "javascript": """function pruneMenuByPermissions(tree, userPermissions) {
  const permSet = new Set(userPermissions || []);

  const prune = (nodes) => {
    const result = [];
    for (const node of nodes || []) {
      if (!node.isFolder && node.requiredPermission && !permSet.has(node.requiredPermission)) {
        continue;
      }
      if (node.isFolder && (!node.children || node.children.length === 0)) {
        continue;
      }
      const children = prune(node.children);
      result.push({
        id: node.id,
        label: node.label,
        children,
      });
    }
    return result;
  };

  return prune(tree);
}""",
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
      if (!node.isFolder && node.requiredPermission && !permSet.has(node.requiredPermission)) {
        continue;
      }
      if (node.isFolder && (!node.children || node.children.length === 0)) {
        continue;
      }
      const children = prune(node.children);
      result.push({
        id: node.id,
        label: node.label,
        children,
      });
    }
    return result;
  };

  return prune(tree);
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's `filterMenuTree` implementation is pre-loaded in the editor, "
                "but query trimming, `expandedIds` selection, and sorting contain subtle defects. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the sidebar filter."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `filterMenuTree`，但搜索词去空格、`expandedIds` 展开条件及排序均存在隐蔽缺陷。"
                "请先阅读代码并运行 Sample Tests，口头说明根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Omits `.trim()` on `query`, causing padded queries like `'  API '` to miss and whitespace-only queries `'   '` to return an empty tree instead of the full tree.",
                "Adds every kept node (`selfMatches || keptChildren.length > 0`) to `expandedSet` instead of only ancestors with `keptChildren.length > 0`, wrongly expanding matched leaves and childless matches.",
                "Returns `Array.from(expandedSet)` in DFS insertion order without sorting lexicographically ascending.",
            ],
            "debug_starter_code": {
                "javascript": """function filterMenuTree(tree, query) {
  const q = String(query || "").toLowerCase();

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
        expandedSet.add(node.id);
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
  return { tree: filteredTree, expandedIds: Array.from(expandedSet) };
}""",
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
  const q = String(query || "").toLowerCase();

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
        expandedSet.add(node.id);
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
  return { tree: filteredTree, expandedIds: Array.from(expandedSet) };
}""",
            },
        },
    },

    # =========================================================================
    # 8. frontend-router-matcher-mid
    # =========================================================================
    "frontend-router-matcher-mid": {
        1: {
            "debug_task_note_en": (
                "A colleague's `matchRoute` implementation is pre-loaded in the editor, "
                "but wildcard routes shadow more specific routes and trailing slashes break exact matches. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the route matcher."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `matchRoute`，但通配符路由会遮蔽更具体的静态/动态路由，且尾部斜杠会导致匹配失败。"
                "请先阅读代码并运行 Sample Tests，口头分析根因后再修复实现。"
            ),
            "debug_bugs_rubric": [
                "Returns the first matching route immediately instead of comparing specificity ranks (static > param > wildcard) across all routes, letting an earlier `'/*'` shadow static and parameterized routes.",
                "Splits segments with `p.slice(1).split('/')` without filtering empty segments, so trailing slashes like `'/users/new/'` leave a trailing `''` and fail to match `'/users/new'`.",
            ],
            "debug_starter_code": {
                "javascript": """function matchRoute(routes, path) {
  const splitSegments = (p) => {
    const raw = String(p || "");
    if (raw === "" || raw === "/") return [];
    return raw.startsWith("/") ? raw.slice(1).split("/") : raw.split("/");
  };
  const pathSegs = splitSegments(path);

  for (const route of routes) {
    const patSegs = splitSegments(route.pattern);
    const hasWildcard = patSegs.length > 0 && patSegs[patSegs.length - 1] === "*";
    const fixedLen = hasWildcard ? patSegs.length - 1 : patSegs.length;

    if (!hasWildcard && patSegs.length !== pathSegs.length) continue;
    if (hasWildcard && pathSegs.length < fixedLen) continue;

    const params = {};
    let matched = true;

    for (let i = 0; i < fixedLen; i++) {
      const seg = patSegs[i];
      if (seg.startsWith(":")) {
        params[seg.slice(1)] = pathSegs[i];
      } else if (seg !== pathSegs[i]) {
        matched = false;
        break;
      }
    }

    if (!matched) continue;

    if (hasWildcard) {
      params["*"] = pathSegs.slice(fixedLen).join("/");
    }

    return { name: route.name, params };
  }

  return null;
}""",
                "typescript": """interface RouteDef {
  name: string;
  pattern: string;
}

interface RouteMatch {
  name: string;
  params: Record<string, string>;
}

function matchRoute(routes: RouteDef[], path: string): RouteMatch | null {
  const splitSegments = (p: string): string[] => {
    const raw = String(p || "");
    if (raw === "" || raw === "/") return [];
    return raw.startsWith("/") ? raw.slice(1).split("/") : raw.split("/");
  };
  const pathSegs = splitSegments(path);

  for (const route of routes) {
    const patSegs = splitSegments(route.pattern);
    const hasWildcard = patSegs.length > 0 && patSegs[patSegs.length - 1] === "*";
    const fixedLen = hasWildcard ? patSegs.length - 1 : patSegs.length;

    if (!hasWildcard && patSegs.length !== pathSegs.length) continue;
    if (hasWildcard && pathSegs.length < fixedLen) continue;

    const params: Record<string, string> = {};
    let matched = true;

    for (let i = 0; i < fixedLen; i++) {
      const seg = patSegs[i];
      if (seg.startsWith(":")) {
        params[seg.slice(1)] = pathSegs[i];
      } else if (seg !== pathSegs[i]) {
        matched = false;
        break;
      }
    }

    if (!matched) continue;

    if (hasWildcard) {
      params["*"] = pathSegs.slice(fixedLen).join("/");
    }

    return { name: route.name, params };
  }

  return null;
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing `resolveNestedRoute` implementation is pre-loaded in the editor, "
                "but query-string parsing, URL hash stripping, and index-child tie-breaking are flawed. "
                "Inspect the code, run Sample Tests, explain each root cause aloud, and fix the resolver."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `resolveNestedRoute`，但查询参数解析、`#hash` 截断及索引子路由的同权重胜出规则存在缺陷。"
                "请阅读代码并运行 Sample Tests，口头说明根因后修复实现。"
            ),
            "debug_bugs_rubric": [
                "Splits `?query` without stripping `#hash` first, leaking `#section-2` into the final query parameter value.",
                "Overwrites `query[k] = v` for repeated keys instead of accumulating repeated values into a string array.",
                "Only replaces `best` when `cmp > 0`, omitting the `cmp === 0 && depth > bestDepth` tie-breaker so a parent route beats its deeper index child (`path: ''`).",
            ],
            "debug_starter_code": {
                "javascript": r"""function resolveNestedRoute(routeTree, fullUrl) {
  const raw = String(fullUrl || "");
  const qIdx = raw.indexOf("?");
  const pathname = qIdx === -1 ? raw.split("#")[0] : raw.slice(0, qIdx);
  const queryStr = qIdx === -1 ? "" : raw.slice(qIdx + 1);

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
      query[k] = v;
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

  const dfs = (nodes, prefixSegs, chainNames, mergedMeta) => {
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
          if (cmp > 0) {
            bestRank = rank;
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
        dfs(node.children, fullSegs, nextNames, nextMeta);
      }
    }
  };

  dfs(routeTree, [], [], {});
  return best;
}""",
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
  const raw = String(fullUrl || "");
  const qIdx = raw.indexOf("?");
  const pathname = qIdx === -1 ? raw.split("#")[0] : raw.slice(0, qIdx);
  const queryStr = qIdx === -1 ? "" : raw.slice(qIdx + 1);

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
      query[k] = v;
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

  const dfs = (
    nodes: RouteNode[] | undefined,
    prefixSegs: string[],
    chainNames: string[],
    mergedMeta: Record<string, any>,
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
          if (cmp > 0) {
            bestRank = rank;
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
        dfs(node.children, fullSegs, nextNames, nextMeta);
      }
    }
  };

  dfs(routeTree, [], [], {});
  return best;
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's `runNavigationPipeline` guard runner is pre-loaded in the editor, "
                "but path normalization, redirect loop trace recording, and max-redirect precedence contain bugs. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the pipeline."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `runNavigationPipeline` 路由守卫流水线，但路径规范化、循环重定向轨迹及重定向次数检查顺序存在缺陷。"
                "请阅读代码并运行 Sample Tests，口头分析根因后修复实现。"
            ),
            "debug_bugs_rubric": [
                "Does not normalize `startPath` or `guard.redirectTo`, leaving trailing slashes (e.g. `'/admin/42/'`) in `trace` and breaking cycle detection between equivalent paths.",
                "Omits the repeated `target` from `trace` when returning `status: 'loop'` (returns `trace` instead of `trace.concat(target)`).",
                "Checks `redirects >= maxRedirects` BEFORE `visited.has(target)`, misclassifying a redirect cycle as `'max_redirects'` when `maxRedirects` is tight.",
            ],
            "debug_starter_code": {
                "javascript": """function runNavigationPipeline(routes, guards, startPath, context, maxRedirects) {
  const splitSegments = (p) => String(p || "").split("/").filter(Boolean);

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

  let currentPath = startPath;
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
        const target = guard.redirectTo;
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
        if (visited.has(target)) {
          return {
            status: "loop",
            path: target,
            route: null,
            params: {},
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
}""",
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

  let currentPath = startPath;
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
        const target = guard.redirectTo || "/";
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
        if (visited.has(target)) {
          return {
            status: "loop",
            path: target,
            route: null,
            params: {},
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
}""",
            },
        },
    },

    # =========================================================================
    # 9. frontend-form-validator-mid
    # =========================================================================
    "frontend-form-validator-mid": {
        1: {
            "debug_task_note_en": (
                "A colleague's `validateForm` schema validator is pre-loaded in the editor, "
                "but optional empty fields, falsy values, and multi-rule error collection are buggy. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the validator."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `validateForm` 表单校验器，但可选空字段处理、假值判空及多规则错误收集存在漏洞。"
                "请阅读代码并运行 Sample Tests，口头说明根因后修复实现。"
            ),
            "debug_bugs_rubric": [
                "Uses `!v` in `isEmpty`, treating valid `0` and `false` as empty while failing to treat whitespace-only strings (`'   '`) as empty.",
                "Evaluates `minLen`/`maxLen`/`pattern` even when an optional field is empty (missing `if (!empty)` guard), falsely rejecting optional `nickname: ''`.",
                "Chains rule checks with `else if` instead of independent `if` statements, stopping at the first failing rule (`MIN_LEN`) and dropping `PATTERN`.",
            ],
            "debug_starter_code": {
                "javascript": """function validateForm(schema, values) {
  const errors = {};
  const isEmpty = (v) => !v;

  for (const [field, rules] of Object.entries(schema)) {
    const val = values ? values[field] : undefined;
    const fieldErrors = [];
    const empty = isEmpty(val);

    if (rules.required && empty) {
      fieldErrors.push("REQUIRED");
    } else if (rules.minLen !== undefined && typeof val === "string" && val.length < rules.minLen) {
      fieldErrors.push("MIN_LEN");
    } else if (rules.maxLen !== undefined && typeof val === "string" && val.length > rules.maxLen) {
      fieldErrors.push("MAX_LEN");
    } else if (rules.min !== undefined && typeof val === "number" && val < rules.min) {
      fieldErrors.push("MIN");
    } else if (rules.max !== undefined && typeof val === "number" && val > rules.max) {
      fieldErrors.push("MAX");
    } else if (rules.pattern !== undefined && typeof val === "string" && !new RegExp(rules.pattern).test(val)) {
      fieldErrors.push("PATTERN");
    } else if (rules.enum !== undefined && !rules.enum.includes(val)) {
      fieldErrors.push("ENUM");
    }

    if (fieldErrors.length > 0) {
      errors[field] = fieldErrors.sort();
    }
  }

  return {
    valid: Object.keys(errors).length === 0,
    errors,
  };
}""",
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
  const isEmpty = (v: any): boolean => !v;

  for (const [field, rules] of Object.entries(schema)) {
    const val = values ? values[field] : undefined;
    const fieldErrors: string[] = [];
    const empty = isEmpty(val);

    if (rules.required && empty) {
      fieldErrors.push("REQUIRED");
    } else if (rules.minLen !== undefined && typeof val === "string" && val.length < rules.minLen) {
      fieldErrors.push("MIN_LEN");
    } else if (rules.maxLen !== undefined && typeof val === "string" && val.length > rules.maxLen) {
      fieldErrors.push("MAX_LEN");
    } else if (rules.min !== undefined && typeof val === "number" && val < rules.min) {
      fieldErrors.push("MIN");
    } else if (rules.max !== undefined && typeof val === "number" && val > rules.max) {
      fieldErrors.push("MAX");
    } else if (rules.pattern !== undefined && typeof val === "string" && !new RegExp(rules.pattern).test(val)) {
      fieldErrors.push("PATTERN");
    } else if (rules.enum !== undefined && !rules.enum.includes(val)) {
      fieldErrors.push("ENUM");
    }

    if (fieldErrors.length > 0) {
      errors[field] = fieldErrors.sort();
    }
  }

  return {
    valid: Object.keys(errors).length === 0,
    errors,
  };
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing `validateConditionalForm` implementation is pre-loaded in the editor, "
                "but hidden fields still leak validation errors, `gtField` handles ties wrongly, and `visibleFields` is unsorted. "
                "Inspect the code, run Sample Tests, diagnose the root causes aloud, and fix the validator."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事实现的 `validateConditionalForm`，但隐藏字段仍会报校验错误、`gtField` 相等边界判断有误且 `visibleFields` 未排序。"
                "请先阅读代码并运行 Sample Tests，口头分析根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Still validates hidden fields instead of skipping them with `continue`, emitting stale errors (e.g. `taxId: ['MIN_LEN']`) when `visibleWhen` is false.",
                "Checks `val < vals[rules.gtField]` instead of `!(val > vals[rules.gtField])` for `gtField`, erroneously accepting equal values (`100 === 100`).",
                "Uses truthiness checks (`if (cond.eq)`) instead of `hasOwnProperty` (breaking falsy `eq: false`/`0`/`''`) and forgets to sort `visibleFields` alphabetically.",
            ],
            "debug_starter_code": {
                "javascript": """function validateConditionalForm(schema, values) {
  const vals = values || {};
  const errors = {};
  const visibleFields = [];

  const isEmpty = (v) => v === undefined || v === null || (typeof v === "string" && v.trim() === "");

  const evalCond = (cond) => {
    if (!cond) return true;
    const target = vals[cond.field];
    if (cond.eq && target !== cond.eq) return false;
    if (cond.neq && target === cond.neq) return false;
    if (cond.in && !cond.in.includes(target)) return false;
    return true;
  };

  for (const [field, rules] of Object.entries(schema)) {
    const isVisible = !rules.visibleWhen || evalCond(rules.visibleWhen);
    if (isVisible) {
      visibleFields.push(field);
    }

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
        val < vals[rules.gtField]
      ) {
        fieldErrors.push("GT_FIELD");
      }
    }

    if (fieldErrors.length > 0) {
      errors[field] = fieldErrors.sort();
    }
  }

  return {
    valid: Object.keys(errors).length === 0,
    visibleFields,
    errors,
  };
}""",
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
    if (cond.eq && target !== cond.eq) return false;
    if (cond.neq && target === cond.neq) return false;
    if (cond.in && !cond.in.includes(target)) return false;
    return true;
  };

  for (const [field, rules] of Object.entries(schema)) {
    const isVisible = !rules.visibleWhen || evalCond(rules.visibleWhen);
    if (isVisible) {
      visibleFields.push(field);
    }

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
        val < vals[rules.gtField]
      ) {
        fieldErrors.push("GT_FIELD");
      }
    }

    if (fieldErrors.length > 0) {
      errors[field] = fieldErrors.sort();
    }
  }

  return {
    valid: Object.keys(errors).length === 0,
    visibleFields,
    errors,
  };
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's `planValidationRecompute` dependency planner is pre-loaded in the editor, "
                "but its in-degree calculation and cycle return contract have subtle graph flaws. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the topological planner."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `planValidationRecompute` 依赖重算规划器，但入度统计范围与成环返回结构存在缺陷。"
                "请先阅读代码并运行 Sample Tests，口头定位根因后再修复代码。"
            ),
            "debug_bugs_rubric": [
                "Counts in-degree from ALL upstream dependencies of each affected node instead of only edges within `affected`, causing unchanged upstream fields (like `'qty'`) to falsely block downstream fields and report a cycle.",
                "When a cycle is detected, returns the partial `order` array instead of `order: []`.",
                "Does not re-sort `ready` lexicographically when newly zero-in-degree nodes are pushed, risking non-deterministic ordering.",
            ],
            "debug_starter_code": {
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
    const upstreams = (dependencies && dependencies[node]) || [];
    inDegree.set(node, new Set(upstreams).size);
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
      }
    }
  }

  if (order.length < affected.size) {
    const orderedSet = new Set(order);
    const blockedFields = [...affected].filter((n) => !orderedSet.has(n)).sort();
    return { hasCycle: true, order, blockedFields };
  }

  return { hasCycle: false, order, blockedFields: [] };
}""",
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
    const upstreams = (dependencies && dependencies[node]) || [];
    inDegree.set(node, new Set<string>(upstreams).size);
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
      }
    }
  }

  if (order.length < affected.size) {
    const orderedSet = new Set<string>(order);
    const blockedFields = [...affected].filter((n) => !orderedSet.has(n)).sort();
    return { hasCycle: true, order, blockedFields };
  }

  return { hasCycle: false, order, blockedFields: [] };
}""",
            },
        },
    },

    # =========================================================================
    # 10. frontend-virtual-list-mid
    # =========================================================================
    "frontend-virtual-list-mid": {
        1: {
            "debug_task_note_en": (
                "A colleague's `computeVisibleWindow` virtual-list calculator is pre-loaded in the editor, "
                "but exact pixel boundaries and overscan `offsetY` positioning have off-by-one bugs. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the window math."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `computeVisibleWindow` 虚拟列表计算逻辑，但像素边界条件与过扫描偏移 `offsetY` 存在差一缺陷。"
                "请先阅读代码并运行 Sample Tests，口头说明根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Binary searches use inclusive comparisons (`>= effectiveScroll` and `<= viewportEnd`) instead of strict half-open overlap (`>` and `<`), including off-screen items touching the exact viewport edges.",
                "Returns `offsetY: offsets[firstVisible]` instead of `offsets[startIndex]`, failing to account for the upward overscan shift.",
            ],
            "debug_starter_code": {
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

  let lo = 0;
  let hi = n - 1;
  while (lo < hi) {
    const mid = (lo + hi) >> 1;
    if (offsets[mid + 1] >= effectiveScroll) {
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
    if (offsets[mid] <= viewportEnd) {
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
    offsetY: offsets[firstVisible],
    totalHeight,
  };
}""",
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
    if (offsets[mid + 1] >= effectiveScroll) {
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
    if (offsets[mid] <= viewportEnd) {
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
    offsetY: offsets[firstVisible],
    totalHeight,
  };
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing `computeScrollToIndex` helper is pre-loaded in the editor, "
                "but `'center'` alignment, `'nearest'` downward scrolling, and `currentScrollTop` clamping have subtle bugs. "
                "Inspect the code, run Sample Tests, explain each bug aloud, and fix the alignment engine."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `computeScrollToIndex`，但 `'center'` 居中公式、`'nearest'` 向下滚动目标及当前滚动位置裁剪存在问题。"
                "请阅读代码并运行 Sample Tests，口头分析根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "`'center'` alignment computes `Math.floor(itemTop - viewportHeight / 2)` instead of `Math.floor(itemTop - (viewportHeight - itemHeight) / 2)`, omitting the item's own height.",
                "In `'nearest'` mode when the target item is below the viewport, scrolls to `itemTop` (top-aligning) instead of `itemBottom - viewportHeight` (minimal scroll to bottom edge).",
                "Does not clamp `currentScrollTop` to `[0, maxScroll]` before checking `'nearest'` visibility.",
            ],
            "debug_starter_code": {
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
  const current = currentScrollTop;

  let raw = current;
  if (align === "start") {
    raw = itemTop;
  } else if (align === "end") {
    raw = itemBottom - viewportHeight;
  } else if (align === "center") {
    raw = Math.floor(itemTop - viewportHeight / 2);
  } else if (align === "nearest") {
    if (itemTop >= current && itemBottom <= current + viewportHeight) {
      raw = current;
    } else if (itemTop < current) {
      raw = itemTop;
    } else {
      raw = itemTop;
    }
  }

  return Math.max(0, Math.min(maxScroll, raw));
}""",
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
  const current = currentScrollTop;

  let raw = current;
  if (align === "start") {
    raw = itemTop;
  } else if (align === "end") {
    raw = itemBottom - viewportHeight;
  } else if (align === "center") {
    raw = Math.floor(itemTop - viewportHeight / 2);
  } else if (align === "nearest") {
    if (itemTop >= current && itemBottom <= current + viewportHeight) {
      raw = current;
    } else if (itemTop < current) {
      raw = itemTop;
    } else {
      raw = itemTop;
    }
  }

  return Math.max(0, Math.min(maxScroll, raw));
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's `applyHeightUpdatesWithAnchoring` implementation is pre-loaded in the editor, "
                "but scroll anchoring jumps when pinned at the top, shifts on anchor self-resizes, and mishandles row shrinks. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the anchoring logic."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `applyHeightUpdatesWithAnchoring`，但在顶部 `scrollTop === 0` 时仍会跳动，且对锚点自身缩放和行高缩小处理不当。"
                "请阅读代码并运行 Sample Tests，口头说明根因后修复代码。"
            ),
            "debug_bugs_rubric": [
                "Adjusts `scrollTop` when `upd.index <= anchor` without requiring `scrollTop > 0`, shifting scroll position when already pinned at `0` or when the anchor row itself resizes.",
                "Only applies `scrollTop += delta` when `delta > 0`, failing to pull `scrollTop` back up when a row above the anchor shrinks.",
            ],
            "debug_starter_code": {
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
    if (upd.index <= anchor && delta > 0) {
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
}""",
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
    if (upd.index <= anchor && delta > 0) {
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
}""",
            },
        },
    },

    # =========================================================================
    # 11. frontend-undo-history-mid
    # =========================================================================
    "frontend-undo-history-mid": {
        1: {
            "debug_task_note_en": (
                "A colleague's `simulateUndoHistory` command stack is pre-loaded in the editor, "
                "but redo-stack invalidation and bounded history eviction have classic stack bugs. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the history manager."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `simulateUndoHistory` 撤销重做栈，但新编辑后未清空重做栈且容量超限时淘汰方向相反。"
                "请先阅读代码并运行 Sample Tests，口头分析根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Forgets to clear `redoStack` (`redoStack.length = 0`) when a new `insert` or `delete` edit is pushed.",
                "Calls `undoStack.pop()` instead of `undoStack.shift()` when `undoStack.length > maxHistory`, discarding the newest command instead of the oldest entry.",
            ],
            "debug_starter_code": {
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
      if (undoStack.length > maxHistory) undoStack.pop();
    } else if (op.type === "delete") {
      if (!op.length || op.length <= 0) continue;
      const deleted = doc.slice(op.pos, op.pos + op.length);
      const cmd = { type: "delete", pos: op.pos, deleted };
      applyCmd(cmd);
      undoStack.push(cmd);
      if (undoStack.length > maxHistory) undoStack.pop();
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
}""",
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
      if (undoStack.length > maxHistory) undoStack.pop();
    } else if (op.type === "delete") {
      if (!op.length || op.length <= 0) continue;
      const deleted = doc.slice(op.pos, op.pos + op.length);
      const cmd: StoredCmd = { type: "delete", pos: op.pos, deleted };
      applyCmd(cmd);
      undoStack.push(cmd);
      if (undoStack.length > maxHistory) undoStack.pop();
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
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing `simulateCoalescedHistory` implementation is pre-loaded in the editor, "
                "but typing-window coalescing boundaries and post-redo group closure have subtle bugs. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the coalescing logic."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `simulateCoalescedHistory`，但连续输入合并时间窗边界及 `redo` 后关闭合并组的逻辑存在缺陷。"
                "请阅读代码并运行 Sample Tests，口头说明根因后修复实现。"
            ),
            "debug_bugs_rubric": [
                "Uses strict `< coalesceMs` instead of inclusive `<= coalesceMs` and fails to refresh `prev.lastTs = op.ts` when coalescing, prematurely splitting continuous typing chains.",
                "Does not reset `canCoalesce = false` on `undo` and `redo`, allowing an insert immediately after `redo` to merge into the redone command.",
            ],
            "debug_starter_code": {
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
        op.ts - prev.lastTs < coalesceMs
      ) {
        prev.text += op.text;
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
}""",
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
        op.ts - prev.lastTs < coalesceMs
      ) {
        prev.text += op.text;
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
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's `simulateTransactionalHistory` engine is pre-loaded in the editor, "
                "but transaction revert ordering, empty commits, and rollback side effects are buggy. "
                "Inspect the code, run Sample Tests, diagnose the root causes aloud, and fix the engine."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事实现的 `simulateTransactionalHistory` 事务历史引擎，但事务回滚/撤销顺序、空事务提交及回滚副作用存在缺陷。"
                "请先阅读代码并运行 Sample Tests，口头分析根因后再修复实现。"
            ),
            "debug_bugs_rubric": [
                "`revertEntry` reverts grouped commands in forward order (`0 .. length - 1`) instead of reverse order (`length - 1 .. 0`), corrupting text on `undo` and `rollbackTx`.",
                "`rollbackTx` erroneously clears `redoStack.length = 0`, wiping existing redo history when a transaction aborts.",
                "`commitTx` pushes `txBuffer` onto `undoStack` even when `txBuffer.length === 0`, creating empty history entries and clearing `redoStack`.",
            ],
            "debug_starter_code": {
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
    for (let i = 0; i < entry.length; i++) {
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
        pushHistory(txBuffer);
        txBuffer = [];
      }
    } else if (op.type === "rollbackTx") {
      if (inTransaction) {
        revertEntry(txBuffer);
        txBuffer = [];
        redoStack.length = 0;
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
}""",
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
    for (let i = 0; i < entry.length; i++) {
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
        pushHistory(txBuffer);
        txBuffer = [];
      }
    } else if (op.type === "rollbackTx") {
      if (inTransaction) {
        revertEntry(txBuffer);
        txBuffer = [];
        redoStack.length = 0;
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
}""",
            },
        },
    },

    # =========================================================================
    # 12. frontend-reactive-signals-senior
    # =========================================================================
    "frontend-reactive-signals-senior": {
        1: {
            "debug_task_note_en": (
                "A colleague's `evaluateSignalGraph` evaluator is pre-loaded in the editor, "
                "but its DAG edge direction, duplicate-dependency in-degree counting, and `max` base value are flawed. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the signal evaluator."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `evaluateSignalGraph`，但依赖图建边方向、重复依赖入度计数及 `max` 初始值均存在缺陷。"
                "请先阅读代码并运行 Sample Tests，口头分析根因后再修复代码。"
            ),
            "debug_bugs_rubric": [
                "Builds dependency edges in reverse (`c.name -> d` instead of `d -> c.name`), causing topological sort to evaluate downstream nodes before their upstream computed dependencies.",
                "Does not deduplicate `c.deps` with a `Set` when counting in-degrees, double-counting repeated computed dependencies.",
                "Initializes `max` evaluation with `let best = 0` instead of `vals[0]`, producing wrong results when all inputs are negative.",
            ],
            "debug_starter_code": {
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
    for (const d of c.deps || []) {
      if (compByName.has(d)) {
        if (!adj.has(c.name)) adj.set(c.name, []);
        adj.get(c.name).push(d);
        inDegree.set(d, inDegree.get(d) + 1);
      }
    }
  }

  const evalOp = (c) => {
    const vals = (c.deps || []).map((d) => values[d]);
    if (c.op === "sum") return vals.reduce((acc, v) => acc + v, 0);
    if (c.op === "mul") return vals.reduce((acc, v) => acc * v, 1);
    if (c.op === "sub") return vals.slice(1).reduce((acc, v) => acc - v, vals[0]);
    if (c.op === "max") {
      let best = 0;
      for (let i = 0; i < vals.length; i++) {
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
}""",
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
    for (const d of c.deps || []) {
      if (compByName.has(d)) {
        if (!adj.has(c.name)) adj.set(c.name, []);
        adj.get(c.name)!.push(d);
        inDegree.set(d, (inDegree.get(d) || 0) + 1);
      }
    }
  }

  const evalOp = (c: ComputedDef): number | string => {
    const vals = (c.deps || []).map((d) => values[d]);
    if (c.op === "sum") return (vals as number[]).reduce((acc, v) => acc + v, 0);
    if (c.op === "mul") return (vals as number[]).reduce((acc, v) => acc * v, 1);
    if (c.op === "sub") return (vals as number[]).slice(1).reduce((acc, v) => acc - v, vals[0] as number);
    if (c.op === "max") {
      let best = 0;
      for (let i = 0; i < vals.length; i++) {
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
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing `simulateGlitchFreeUpdates` reactive engine is pre-loaded in the editor, "
                "but diamond graphs recompute join nodes multiple times and no-op writes trigger wasted work. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the propagation logic."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事实现的 `simulateGlitchFreeUpdates` 响应式引擎，但菱形依赖会导致汇合节点重复计算，且同值写入也会触发无效重算。"
                "请阅读代码并运行 Sample Tests，口头定位根因后再修复实现。"
            ),
            "debug_bugs_rubric": [
                "Propagates updates via naive BFS without topological ordering/deduplication, recomputing diamond join nodes once per incoming branch (glitch).",
                "Omits the `values[upd.signal] === upd.value` early no-op check, triggering unnecessary recomputations when a signal's value does not change.",
            ],
            "debug_starter_code": {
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
    values[upd.signal] = upd.value;
    const queue = [...(children.get(upd.signal) || [])];
    for (let i = 0; i < queue.length; i++) {
      const name = queue[i];
      values[name] = evalOp(compByName.get(name));
      recomputesByNode[name] += 1;
      totalRecomputes += 1;
      for (const nxt of children.get(name) || []) {
        queue.push(nxt);
      }
    }
  }

  return { values, totalRecomputes, recomputesByNode };
}""",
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
    values[upd.signal] = upd.value;
    const queue: string[] = [...(children.get(upd.signal) || [])];
    for (let i = 0; i < queue.length; i++) {
      const name = queue[i];
      values[name] = evalOp(compByName.get(name)!);
      recomputesByNode[name] += 1;
      totalRecomputes += 1;
      for (const nxt of children.get(name) || []) {
        queue.push(nxt);
      }
    }
  }

  return { values, totalRecomputes, recomputesByNode };
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's `simulateBatchedReactive` engine is pre-loaded in the editor, "
                "but batched signal writes flush eagerly per write and unchanged computed nodes fail to short-circuit downstream work. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the scheduler."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事实现的 `simulateBatchedReactive`，但 `batch` 批量写入仍逐条触发传播，且计算值未变化时没有阻断下游重算。"
                "请先阅读代码并运行 Sample Tests，口头说明根因后再修复实现。"
            ),
            "debug_bugs_rubric": [
                "`batch` calls `propagate` immediately for each inner write instead of collecting net changed signals across the whole batch and propagating once at batch end.",
                "`propagate` marks all transitive descendants dirty up front instead of only marking direct children and propagating dirtiness further only when `newVal !== values[name]`.",
            ],
            "debug_starter_code": {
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
    const bfs = [];
    for (const sig of changedSignals) {
      for (const ch of children.get(sig) || []) {
        if (!dirty.has(ch)) {
          dirty.add(ch);
          bfs.push(ch);
        }
      }
    }
    for (let i = 0; i < bfs.length; i++) {
      for (const nxt of children.get(bfs[i]) || []) {
        if (!dirty.has(nxt)) {
          dirty.add(nxt);
          bfs.push(nxt);
        }
      }
    }
    for (const name of topoOrder) {
      if (!dirty.has(name)) continue;
      values[name] = evalOp(compByName.get(name));
      recomputesByNode[name] += 1;
      totalRecomputes += 1;
    }
  };

  for (const op of operations || []) {
    if (op.type === "set") {
      if (values[op.signal] !== op.value) {
        values[op.signal] = op.value;
        propagate(new Set([op.signal]));
      }
    } else if (op.type === "batch") {
      for (const s of op.sets || []) {
        if (values[s.signal] !== s.value) {
          values[s.signal] = s.value;
          propagate(new Set([s.signal]));
        }
      }
    }
  }

  return { values, totalRecomputes, recomputesByNode };
}""",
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
    const bfs: string[] = [];
    for (const sig of changedSignals) {
      for (const ch of children.get(sig) || []) {
        if (!dirty.has(ch)) {
          dirty.add(ch);
          bfs.push(ch);
        }
      }
    }
    for (let i = 0; i < bfs.length; i++) {
      for (const nxt of children.get(bfs[i]) || []) {
        if (!dirty.has(nxt)) {
          dirty.add(nxt);
          bfs.push(nxt);
        }
      }
    }
    for (const name of topoOrder) {
      if (!dirty.has(name)) continue;
      values[name] = evalOp(compByName.get(name)!);
      recomputesByNode[name] += 1;
      totalRecomputes += 1;
    }
  };

  for (const op of operations || []) {
    if (op.type === "set") {
      if (values[op.signal] !== op.value) {
        values[op.signal] = op.value;
        propagate(new Set([op.signal]));
      }
    } else if (op.type === "batch") {
      for (const s of op.sets || []) {
        if (values[s.signal] !== s.value) {
          values[s.signal] = s.value;
          propagate(new Set([s.signal]));
        }
      }
    }
  }

  return { values, totalRecomputes, recomputesByNode };
}""",
            },
        },
    },

    # =========================================================================
    # 13. frontend-query-cache-senior
    # =========================================================================
    "frontend-query-cache-senior": {
        1: {
            "debug_task_note_en": (
                "A colleague's `simulateCacheLifecycle` implementation is pre-loaded in the editor, "
                "but freshness boundaries and inactive garbage-collection timing are flawed. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the cache lifecycle."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `simulateCacheLifecycle`，但缓存新鲜度边界与无订阅 GC 回收计时存在缺陷。"
                "请先阅读代码并运行 Sample Tests，口头说明根因后再修复实现。"
            ),
            "debug_bugs_rubric": [
                "Uses `op.ts - entry.updatedAt <= staleTime` instead of strict `< staleTime`, classifying exact-boundary reads (`ts === updatedAt + staleTime`) as `'fresh'` instead of `'stale'`.",
                "Computes GC expiry from `entry.updatedAt` instead of `entry.inactiveSince`, prematurely evicting a recently-unsubscribed entry whose data is older than `gcTime`.",
            ],
            "debug_starter_code": {
                "javascript": """function simulateCacheLifecycle(staleTime, gcTime, ops) {
  const subs = new Map();
  const entries = new Map();
  const evicted = new Set();
  const results = [];

  const runGc = (ts) => {
    for (const [k, entry] of entries.entries()) {
      const count = subs.get(k) || 0;
      if (count === 0 && ts - entry.updatedAt >= gcTime) {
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
        const status = op.ts - entry.updatedAt <= staleTime ? "fresh" : "stale";
        results.push({ key: op.key, ts: op.ts, status, data: entry.data });
      } else if (evicted.has(op.key)) {
        results.push({ key: op.key, ts: op.ts, status: "gc-evicted", data: null });
      } else {
        results.push({ key: op.key, ts: op.ts, status: "miss", data: null });
      }
    }
  }

  return results;
}""",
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
      if (count === 0 && ts - entry.updatedAt >= gcTime) {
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
        const status = op.ts - entry.updatedAt <= staleTime ? "fresh" : "stale";
        results.push({ key: op.key, ts: op.ts, status, data: entry.data });
      } else if (evicted.has(op.key)) {
        results.push({ key: op.key, ts: op.ts, status: "gc-evicted", data: null });
      } else {
        results.push({ key: op.key, ts: op.ts, status: "miss", data: null });
      }
    }
  }

  return results;
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing `simulateQueryDedupeAndInvalidate` implementation is pre-loaded in the editor, "
                "but concurrent deduplication, stale cache revalidation, and prefix invalidation have subtle flaws. "
                "Inspect the code, run Sample Tests, diagnose the root causes aloud, and fix the query client."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `simulateQueryDedupeAndInvalidate`，但在并发请求去重、失效缓存重新拉取及前缀匹配失效逻辑上存在缺陷。"
                "请阅读代码并运行 Sample Tests，口头分析根因后再修复。"
            ),
            "debug_bugs_rubric": [
                "Returns `'cache-hit'` whenever `cacheMap.get(k)` exists without checking `!cached.stale`, serving invalidated stale entries instead of refetching.",
                "Omits the `inFlight.has(k)` deduplication check on `'fetch'`, firing redundant network fetches for concurrent identical requests.",
                "Matches invalidation prefixes using string `k.startsWith(op.prefix.join('/'))` instead of segment-by-segment array matching, and fails to flag in-flight requests as `invalidatedWhileInFlight`.",
            ],
            "debug_starter_code": {
                "javascript": """function simulateQueryDedupeAndInvalidate(ops) {
  const cacheMap = new Map();
  const inFlight = new Map();
  const events = [];
  let networkFetches = 0;

  for (const op of ops || []) {
    if (op.type === "fetch") {
      const k = op.queryKey.join("/");
      const cached = cacheMap.get(k);
      if (cached) {
        events.push({ requestId: op.requestId, action: "cache-hit" });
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
        stale: false,
      });
    } else if (op.type === "invalidate") {
      const prefixStr = op.prefix.join("/");
      for (const [k, entry] of cacheMap.entries()) {
        if (k.startsWith(prefixStr)) {
          entry.stale = true;
        }
      }
    }
  }

  const cache = {};
  for (const [k, entry] of cacheMap.entries()) {
    cache[k] = { data: entry.data, stale: entry.stale };
  }

  return { networkFetches, events, cache };
}""",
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

  for (const op of ops || []) {
    if (op.type === "fetch") {
      const k = op.queryKey.join("/");
      const cached = cacheMap.get(k);
      if (cached) {
        events.push({ requestId: op.requestId, action: "cache-hit" });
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
        stale: false,
      });
    } else if (op.type === "invalidate") {
      const prefixStr = op.prefix.join("/");
      for (const [k, entry] of cacheMap.entries()) {
        if (k.startsWith(prefixStr)) {
          entry.stale = true;
        }
      }
    }
  }

  const cache: Record<string, { data: any; stale: boolean }> = {};
  for (const [k, entry] of cacheMap.entries()) {
    cache[k] = { data: entry.data, stale: entry.stale };
  }

  return { networkFetches, events, cache };
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's `simulateOptimisticMutations` manager is pre-loaded in the editor, "
                "but out-of-order rollbacks clobber newer committed or pending mutations and `serverPatch` overrides are ignored. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the state derivation."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `simulateOptimisticMutations` 乐观更新管理器，但乱序回滚会覆盖已提交或更新的待定变更，且忽略了 `serverPatch`。"
                "请先阅读代码并运行 Sample Tests，口头说明根因后重构修复。"
            ),
            "debug_bugs_rubric": [
                "Stores a naive pre-mutation `prevSnapshot` of `uiState` and restores it directly on `'fail'`, wiping out later succeeded commits or overlapping still-pending mutations instead of re-deriving `uiState` from `serverState` + remaining `pending` patches.",
                "On `'succeed'`, always merges the optimistic `removed.patch` into `serverState` and ignores `op.serverPatch` when provided.",
            ],
            "debug_starter_code": {
                "javascript": """function simulateOptimisticMutations(initialState, ops) {
  const serverState = Object.assign({}, initialState);
  let uiState = Object.assign({}, initialState);
  const pending = [];
  const snapshots = [];

  for (const op of ops || []) {
    if (op.type === "mutate") {
      pending.push({
        id: op.id,
        patch: Object.assign({}, op.patch),
        prevSnapshot: Object.assign({}, uiState),
      });
      Object.assign(uiState, op.patch);
    } else if (op.type === "succeed") {
      const idx = pending.findIndex((m) => m.id === op.id);
      if (idx === -1) continue;
      const [removed] = pending.splice(idx, 1);
      Object.assign(serverState, removed.patch);
    } else if (op.type === "fail") {
      const idx = pending.findIndex((m) => m.id === op.id);
      if (idx === -1) continue;
      const [removed] = pending.splice(idx, 1);
      uiState = Object.assign({}, removed.prevSnapshot);
    } else if (op.type === "snapshot") {
      snapshots.push(Object.assign({}, uiState));
    }
  }

  return {
    serverState,
    uiState,
    pendingIds: pending.map((m) => m.id),
    snapshots,
  };
}""",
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
  let uiState: Record<string, any> = Object.assign({}, initialState);
  const pending: Array<{ id: string; patch: Record<string, any>; prevSnapshot: Record<string, any> }> = [];
  const snapshots: Array<Record<string, any>> = [];

  for (const op of ops || []) {
    if (op.type === "mutate") {
      pending.push({
        id: op.id,
        patch: Object.assign({}, op.patch),
        prevSnapshot: Object.assign({}, uiState),
      });
      Object.assign(uiState, op.patch);
    } else if (op.type === "succeed") {
      const idx = pending.findIndex((m) => m.id === op.id);
      if (idx === -1) continue;
      const [removed] = pending.splice(idx, 1);
      Object.assign(serverState, removed.patch);
    } else if (op.type === "fail") {
      const idx = pending.findIndex((m) => m.id === op.id);
      if (idx === -1) continue;
      const [removed] = pending.splice(idx, 1);
      uiState = Object.assign({}, removed.prevSnapshot);
    } else if (op.type === "snapshot") {
      snapshots.push(Object.assign({}, uiState));
    }
  }

  return {
    serverState,
    uiState,
    pendingIds: pending.map((m) => m.id),
    snapshots,
  };
}""",
            },
        },
    },

    # =========================================================================
    # 14. frontend-layout-flexbox-senior
    # =========================================================================
    "frontend-layout-flexbox-senior": {
        1: {
            "debug_task_note_en": (
                "A colleague's `autoPlaceWidgets` grid placement function is pre-loaded in the editor, "
                "but rectangle collision boundaries and oversized widget width clamping have bugs. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the layout placer."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `autoPlaceWidgets` 仪表盘网格自动布局代码，但矩形碰撞边界与超宽组件宽度裁剪存在缺陷。"
                "请先阅读代码并运行 Sample Tests，口头分析根因后再修复实现。"
            ),
            "debug_bugs_rubric": [
                "`overlaps` uses non-strict `<=` instead of strict `<`, treating edge-touching adjacent widgets as colliding and leaving spurious gaps.",
                "Does not clamp `effW = Math.min(wSpec.w, cols)`, leaving oversized widgets wider than `cols` instead of clamping to the grid column count.",
            ],
            "debug_starter_code": {
                "javascript": """function autoPlaceWidgets(cols, widgets) {
  const placed = [];

  const overlaps = (a, b) =>
    a.x <= b.x + b.w && b.x <= a.x + a.w && a.y <= b.y + b.h && b.y <= a.y + a.h;

  for (const wSpec of widgets || []) {
    const effW = wSpec.w;
    const effH = wSpec.h;
    const maxX = Math.max(0, cols - effW);
    let found = null;
    for (let y = 0; !found; y++) {
      for (let x = 0; x <= maxX; x++) {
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
}""",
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
    a.x <= b.x + b.w && b.x <= a.x + a.w && a.y <= b.y + b.h && b.y <= a.y + a.h;

  for (const wSpec of widgets || []) {
    const effW = wSpec.w;
    const effH = wSpec.h;
    const maxX = Math.max(0, cols - effW);
    let found: PlacedWidget | null = null;
    for (let y = 0; !found; y++) {
      for (let x = 0; x <= maxX; x++) {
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
}""",
            },
        },
        2: {
            "debug_task_note_en": (
                "An existing `compactVertical` gravity compactor is pre-loaded in the editor, "
                "but it ignores initial vertical ordering and lets lower widgets teleport above wide blocking bars. "
                "Inspect the code, run Sample Tests, diagnose the root causes aloud, and fix the compaction algorithm."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `compactVertical` 垂直重力压缩算法，但它未按初始 `(y, x, id)` 排序，且允许下方组件穿透宽遮挡栏上移。"
                "请阅读代码并运行 Sample Tests，口头说明根因后修复实现。"
            ),
            "debug_bugs_rubric": [
                "Compacts widgets in raw input array order without sorting by `(y ASC, x ASC, id ASC)` first (and omits sorting the final output), letting lower widgets jump ahead of higher ones.",
                "Scans from `y = 0` for the first non-overlapping cell instead of placing at `max(p.y + p.h)` over horizontally overlapping widgets, letting small widgets teleport through gaps above a wide ceiling bar.",
            ],
            "debug_starter_code": {
                "javascript": """function compactVertical(cols, layout) {
  const overlaps = (a, b) =>
    a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;

  const items = (layout || []).map((item) => {
    const w = Math.min(item.w, cols);
    const x = Math.max(0, Math.min(item.x, cols - w));
    return { id: item.id, x, y: item.y, w, h: item.h };
  });

  const compacted = [];
  for (const item of items) {
    let ny = 0;
    while (true) {
      const cand = { id: item.id, x: item.x, y: ny, w: item.w, h: item.h };
      if (!compacted.some((p) => overlaps(cand, p))) {
        compacted.push(cand);
        break;
      }
      ny += 1;
    }
  }

  return compacted;
}""",
                "typescript": """interface PlacedWidget {
  id: string;
  x: number;
  y: number;
  w: number;
  h: number;
}

function compactVertical(cols: number, layout: PlacedWidget[]): PlacedWidget[] {
  const overlaps = (a: PlacedWidget, b: PlacedWidget): boolean =>
    a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;

  const items: PlacedWidget[] = (layout || []).map((item) => {
    const w = Math.min(item.w, cols);
    const x = Math.max(0, Math.min(item.x, cols - w));
    return { id: item.id, x, y: item.y, w, h: item.h };
  });

  const compacted: PlacedWidget[] = [];
  for (const item of items) {
    let ny = 0;
    while (true) {
      const cand: PlacedWidget = { id: item.id, x: item.x, y: ny, w: item.w, h: item.h };
      if (!compacted.some((p) => overlaps(cand, p))) {
        compacted.push(cand);
        break;
      }
      ny += 1;
    }
  }

  return compacted;
}""",
            },
        },
        3: {
            "debug_task_note_en": (
                "A colleague's `moveWidgetAndCompact` drag-and-drop handler is pre-loaded in the editor, "
                "but collision pushing fails to cascade downstream, target coordinates are unclamped, and empty gaps are never re-compacted. "
                "Read the code, run Sample Tests, diagnose the root causes aloud, and fix the layout engine."
            ),
            "debug_task_note_zh": (
                "编辑器中已预加载同事编写的 `moveWidgetAndCompact` 拖拽布局逻辑，但碰撞推挤缺少级联传播、目标坐标未裁剪且拖拽结束后未重新压缩空隙。"
                "请阅读代码并运行 Sample Tests，口头分析根因后再修复实现。"
            ),
            "debug_bugs_rubric": [
                "Only resolves direct collisions with `moved` in a single pass instead of cascading via a queue, leaving pushed widgets overlapping further downstream widgets.",
                "Returns `items.sort(cmp)` directly without running vertical compaction afterward, leaving gaps at the moved widget's previous spot.",
                "Does not clamp `targetX` to `[0, cols - moved.w]` and `targetY` to `>= 0` before running collision checks.",
            ],
            "debug_starter_code": {
                "javascript": """function moveWidgetAndCompact(cols, layout, moveId, targetX, targetY) {
  const cmp = (a, b) => a.y - b.y || a.x - b.x || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
  const overlaps = (a, b) =>
    a.x < b.x + b.w && b.x < a.x + a.w && a.y < b.y + b.h && b.y < a.y + a.h;

  const items = (layout || []).map((item) => {
    const w = Math.min(item.w, cols);
    const x = Math.max(0, Math.min(item.x, cols - w));
    return { id: item.id, x, y: item.y, w, h: item.h };
  });

  const moved = items.find((it) => it.id === moveId);
  if (!moved) {
    return items.sort(cmp);
  }

  moved.x = targetX;
  moved.y = targetY;

  for (const other of items) {
    if (other.id !== moved.id && overlaps(moved, other)) {
      const nextY = moved.y + moved.h;
      if (other.y < nextY) {
        other.y = nextY;
      }
    }
  }

  items.sort(cmp);
  return items;
}""",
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

  const items: PlacedWidget[] = (layout || []).map((item) => {
    const w = Math.min(item.w, cols);
    const x = Math.max(0, Math.min(item.x, cols - w));
    return { id: item.id, x, y: item.y, w, h: item.h };
  });

  const moved = items.find((it) => it.id === moveId);
  if (!moved) {
    return items.sort(cmp);
  }

  moved.x = targetX;
  moved.y = targetY;

  for (const other of items) {
    if (other.id !== moved.id && overlaps(moved, other)) {
      const nextY = moved.y + moved.h;
      if (other.y < nextY) {
        other.y = nextY;
      }
    }
  }

  items.sort(cmp);
  return items;
}""",
            },
        },
    },
}
