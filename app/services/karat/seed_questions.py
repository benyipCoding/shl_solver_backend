"""High-fidelity Karat-style progressive seed question sets (Backend + Frontend).

Each question set includes:
- 2 realistic English technical discussion questions with rubric key points & follow-ups
- 3 progressive coding parts (Part 1 -> Part 2 -> Part 3) with dense realistic English
  problem statements, reading traps, English-only glossary terms, starter code,
  verified reference solutions, visible tests, hidden tests, and a 3-step hint ladder.
"""
from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.karat import KaratQuestionSet
from app.services.karat.seed_compiled import add_compiled_variants
from app.services.karat.seed_pack_backend import BACKEND_EXTRA_SEED_SETS
from app.services.karat.seed_pack_backend_junior import BACKEND_JUNIOR_SEED_SETS
from app.services.karat.seed_pack_devops import DEVOPS_EXTRA_SEED_SETS
from app.services.karat.seed_pack_devops_junior import DEVOPS_JUNIOR_SEED_SETS
from app.services.karat.seed_pack_frontend import FRONTEND_EXTRA_SEED_SETS
from app.services.karat.seed_pack_frontend_junior import FRONTEND_JUNIOR_SEED_SETS
from app.services.karat.seed_debug_variants import SEED_DEBUG_VARIANTS
from app.services.karat.seed_discussion_extra import SEED_EXTRA_DISCUSSIONS
from app.services.karat.seed_questions_extended import EXTENDED_SEED_QUESTION_SETS
from app.services.karat.seed_questions_zh import SEED_TRANSLATIONS_ZH


SEED_QUESTION_SETS: list[dict] = [
    # =========================================================================
    # BACKEND 1 (Mid): Badge Access & Security Audit Log Analyzer
    # =========================================================================
    {
        "slug": "backend-badge-audit-mid",
        "title": "Badge Access & Security Audit Log Analyzer",
        "domain": "backend",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Badge Access & Security Audit Log Analyzer",
            "domain": "backend",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Analyze office badge reader events to detect protocol violations, rapid entry bursts, and overlapping room occupancy.",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Redis Caching & Permission Invalidation",
                    "prompt_en": "Suppose your backend service caches each employee's building access permissions in Redis with a 15-minute TTL. If an employee is suddenly offboarded and their badge must be revoked immediately, what are the failure modes of a pure TTL cache, and how would you redesign the invalidation strategy?",
                    "key_points": [
                        "Stale permission window up to 15 minutes creates a security vulnerability",
                        "Active invalidation / delete-on-write on revocation events",
                        "Publish-subscribe or event-driven cache busting across replicas",
                        "Fail-closed vs fail-open trade-off if Redis is unavailable",
                    ],
                    "follow_ups": [
                        "What happens if the database transaction succeeds, but the Redis delete call fails due to a transient network timeout?",
                        "How would you keep audit logging reliable without blocking badge swipe latency?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Database Indexing & High-Volume Audit Logs",
                    "prompt_en": "Our badge audit table now stores 500 million rows with columns (id, employee_id, action, swiped_at). Security analysts frequently run queries filtering by employee_id over the past 7 days, ordered by swiped_at descending. What composite index would you create, why does column order matter, and how would you manage table growth over time?",
                    "key_points": [
                        "Composite B-Tree index on (employee_id, swiped_at DESC)",
                        "Equality predicate column (employee_id) must precede range/sort column (swiped_at)",
                        "Time-based table partitioning (e.g., monthly partitions) and cold storage archival",
                        "Write amplification trade-off of adding extra indexes",
                    ],
                    "follow_ups": [
                        "Would that same index help a query that only filters by swiped_at across all employees?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Detect Mismatched Badge Swipes",
                    "prompt_markdown_en": """### Background
We are building a security audit tool for an office badge reader system. Every time an employee enters or exits the secure room, the badge reader emits a tuple `[employee_name, action]`, where `action` is either `"enter"` or `"exit"`.

### Problem Statement
Given a chronological list `records` representing all badge swipes for a single day, the secure room is guaranteed to be **empty at the start of the day** and **must be empty at the end of the day**.

Write a function `find_mismatched_entries(records)` (JS/TS: `findMismatchedEntries(records)`) that returns a two-element list `[missing_exit, missing_enter]`:
1. `missing_exit`: a **sorted list of unique employee names** who entered the room without a matching exit (including anyone still inside the room at the end of the day, or anyone who swiped `"enter"` twice in a row without exiting in between).
2. `missing_enter`: a **sorted list of unique employee names** who exited the room without a matching prior entry (including anyone who swiped `"exit"` while already outside).

### Constraints & Notes
- Each employee may appear **at most once** in `missing_exit` and **at most once** in `missing_enter`, even if they committed multiple violations.
- The **same employee** may appear in **both** lists if they committed both kinds of violations during the day.
- Input `records` may be empty (`[]`), in which case return `[[], []]`.

### Example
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
Output: [["Jennifer", "Paul"], ["Curtis"]]
```""",
                    "glossary_en": {
                        "chronological": "Arranged in the exact order that events occurred in time.",
                        "mismatched": "Lacking a corresponding pair (an enter without an exit, or an exit without an enter).",
                        "unique": "Appearing at most once, with all duplicates removed.",
                    },
                    "reading_traps": [
                        "Employees still inside at the end of the day belong in missing_exit",
                        "Swiping enter twice in a row records a missing_exit violation while keeping the employee inside",
                        "Output lists must be deduplicated AND sorted alphabetically",
                        "Same employee can appear in both output lists",
                    ],
                    "entry_function": {
                        "python": "find_mismatched_entries",
                        "javascript": "findMismatchedEntries",
                        "typescript": "findMismatchedEntries",
                    },
                    "starter_code": {
                        "python": """def find_mismatched_entries(records: list[list[str]]) -> list[list[str]]:
    # Write your solution here
    pass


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
""",
                        "javascript": """function findMismatchedEntries(records) {
  // Write your solution here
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
""",
                        "typescript": """function findMismatchedEntries(records: [string, string][]): [string[], string[]] {
  // Write your solution here
  return [[], []];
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
""",
                    },
                    "reference_solution": {
                        "python": """def find_mismatched_entries(records: list[list[str]]) -> list[list[str]]:
    inside = set()
    missing_exit = set()
    missing_enter = set()
    for name, action in records:
        if action == "enter":
            if name in inside:
                missing_exit.add(name)
            else:
                inside.add(name)
        elif action == "exit":
            if name not in inside:
                missing_enter.add(name)
            else:
                inside.remove(name)
    missing_exit.update(inside)
    return [sorted(missing_exit), sorted(missing_enter)]
""",
                        "javascript": """function findMismatchedEntries(records) {
  const inside = new Set();
  const missingExit = new Set();
  const missingEnter = new Set();
  for (const [name, action] of records) {
    if (action === "enter") {
      if (inside.has(name)) {
        missingExit.add(name);
      } else {
        inside.add(name);
      }
    } else if (action === "exit") {
      if (!inside.has(name)) {
        missingEnter.add(name);
      } else {
        inside.delete(name);
      }
    }
  }
  for (const name of inside) missingExit.add(name);
  return [[...missingExit].sort(), [...missingEnter].sort()];
}
""",
                        "typescript": """function findMismatchedEntries(records: [string, string][]): [string[], string[]] {
  const inside = new Set<string>();
  const missingExit = new Set<string>();
  const missingEnter = new Set<string>();
  for (const [name, action] of records) {
    if (action === "enter") {
      if (inside.has(name)) {
        missingExit.add(name);
      } else {
        inside.add(name);
      }
    } else if (action === "exit") {
      if (!inside.has(name)) {
        missingEnter.add(name);
      } else {
        inside.delete(name);
      }
    }
  }
  for (const name of inside) missingExit.add(name);
  return [[...missingExit].sort(), [...missingEnter].sort()];
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "sample_mixed_violations",
                            "args": [[
                                ["Paul", "enter"], ["Paul", "enter"], ["Curtis", "exit"],
                                ["Paul", "exit"], ["Martha", "enter"], ["Martha", "exit"],
                                ["Jennifer", "enter"],
                            ]],
                            "expected": [["Jennifer", "Paul"], ["Curtis"]],
                        },
                        {
                            "name": "all_valid_swipes",
                            "args": [[["Alice", "enter"], ["Alice", "exit"], ["Bob", "enter"], ["Bob", "exit"]]],
                            "expected": [[], []],
                        },
                    ],
                    "hidden_tests": [
                        {"name": "empty_records", "args": [[]], "expected": [[], []]},
                        {
                            "name": "same_employee_both_lists",
                            "args": [[["Sam", "exit"], ["Sam", "enter"], ["Sam", "enter"], ["Sam", "exit"], ["Sam", "enter"]]],
                            "expected": [["Sam"], ["Sam"]],
                        },
                        {
                            "name": "multiple_exits_without_enter",
                            "args": [[["Zoe", "exit"], ["Amy", "exit"], ["Zoe", "exit"]]],
                            "expected": [[], ["Amy", "Zoe"]],
                        },
                    ],
                    "expected_complexity": {"time": "O(N + U log U)", "space": "O(U)"},
                    "hint_ladder": [
                        "Think about tracking each employee's current room state (inside vs outside) as you scan chronologically.",
                        "Using a set for employees currently inside makes checking duplicate enters and unexpected exits O(1).",
                        "Don't forget anyone still left in the `inside` set after the loop ends—they also missed an exit.",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Rapid 60-Minute Access Bursts",
                    "prompt_markdown_en": """### Problem Statement
The security team now wants to detect employees who badge into the secure room **3 or more times within any 1-hour (60-minute) period**.

You are given `badge_times`, a list of `[employee_name, time_str]` pairs where `time_str` is a 24-hour clock string without a colon (e.g., `"830"` means 08:30, `"1315"` means 13:15, `"0"` or `"5"` means 00:00 / 00:05). **The input list is NOT guaranteed to be sorted by time.**

Write `find_burst_access(badge_times)` (JS/TS: `findBurstAccess(badge_times)`) returning a dictionary/object mapping each flagged `employee_name` to the **chronologically sorted list of original `time_str` values** belonging to their **earliest** qualifying 1-hour window.

### Crucial Rules
- A 1-hour window is **inclusive on both endpoints**: e.g., `"855"` to `"955"` is **60 minutes** (NOT 100!). Notice that `"855"` (535 min) and `"955"` (595 min) differ by exactly 60 minutes.
- Include **all** badge times falling inside that earliest 1-hour window starting at the first swipe of the qualifying window (not just the first 3).
- Do not include employees who never have 3+ swipes within 60 minutes.
- Preserve the original string representation of each timestamp in the output list.

### Example
```text
badge_times = [
  ["Paul", "1355"], ["Paul", "1315"], ["Paul", "1405"], ["Paul", "1320"],
  ["John", "830"], ["John", "835"], ["John", "855"], ["John", "915"], ["John", "930"],
  ["John", "1630"]
]
Output:
{
  "Paul": ["1315", "1320", "1355", "1405"],
  "John": ["830", "835", "855", "915", "930"]
}
```""",
                    "glossary_en": {
                        "inclusive": "Including both the start and end boundary values (difference <= 60 minutes).",
                        "qualifying window": "A contiguous time span that satisfies the required condition (at least 3 swipes within 60 minutes).",
                    },
                    "reading_traps": [
                        "Input timestamps are NOT sorted",
                        "HHMM arithmetic mistake: 955 - 855 = 100 numerically, which is actually 60 minutes (must convert to minutes since midnight)",
                        "Return ALL swipes in the earliest qualifying window, not just the first 3",
                        "Preserve original time_str formatting (e.g. '830', not '0830' or integer 830)",
                    ],
                    "entry_function": {
                        "python": "find_burst_access",
                        "javascript": "findBurstAccess",
                        "typescript": "findBurstAccess",
                    },
                    "starter_code": {
                        "python": """def find_burst_access(badge_times: list[list[str]]) -> dict[str, list[str]]:
    # Write your solution here
    pass


if __name__ == "__main__":
    sample = [
        ["Paul", "1355"], ["Paul", "1315"], ["Paul", "1405"], ["Paul", "1320"],
        ["John", "830"], ["John", "835"], ["John", "855"], ["John", "915"], ["John", "930"],
    ]
    print(find_burst_access(sample))
""",
                        "javascript": """function findBurstAccess(badgeTimes) {
  // Write your solution here
}

const sample = [
  ["Paul", "1355"], ["Paul", "1315"], ["Paul", "1405"], ["Paul", "1320"],
  ["John", "830"], ["John", "835"], ["John", "855"], ["John", "915"], ["John", "930"],
];
console.log(findBurstAccess(sample));
""",
                        "typescript": """function findBurstAccess(badgeTimes: [string, string][]): Record<string, string[]> {
  // Write your solution here
  return {};
}
""",
                    },
                    "reference_solution": {
                        "python": """def find_burst_access(badge_times: list[list[str]]) -> dict[str, list[str]]:
    def to_minutes(t: str) -> int:
        val = int(t)
        return (val // 100) * 60 + (val % 100)

    by_user: dict[str, list[tuple[int, str]]] = {}
    for name, t_str in badge_times:
        by_user.setdefault(name, []).append((to_minutes(t_str), t_str))

    result: dict[str, list[str]] = {}
    for name, entries in by_user.items():
        entries.sort(key=lambda x: x[0])
        n = len(entries)
        for i in range(n):
            j = i
            while j < n and entries[j][0] - entries[i][0] <= 60:
                j += 1
            if j - i >= 3:
                result[name] = [entries[k][1] for k in range(i, j)]
                break
    return result
""",
                        "javascript": """function findBurstAccess(badgeTimes) {
  const toMinutes = (t) => {
    const val = parseInt(t, 10);
    return Math.floor(val / 100) * 60 + (val % 100);
  };
  const byUser = new Map();
  for (const [name, tStr] of badgeTimes) {
    if (!byUser.has(name)) byUser.set(name, []);
    byUser.get(name).push([toMinutes(tStr), tStr]);
  }
  const result = {};
  for (const [name, entries] of byUser.entries()) {
    entries.sort((a, b) => a[0] - b[0]);
    for (let i = 0; i < entries.length; i++) {
      let j = i;
      while (j < entries.length && entries[j][0] - entries[i][0] <= 60) {
        j++;
      }
      if (j - i >= 3) {
        result[name] = entries.slice(i, j).map((e) => e[1]);
        break;
      }
    }
  }
  return result;
}
""",
                        "typescript": """function findBurstAccess(badgeTimes: [string, string][]): Record<string, string[]> {
  const toMinutes = (t: string): number => {
    const val = parseInt(t, 10);
    return Math.floor(val / 100) * 60 + (val % 100);
  };
  const byUser = new Map<string, [number, string][]>();
  for (const [name, tStr] of badgeTimes) {
    const list = byUser.get(name) ?? [];
    list.push([toMinutes(tStr), tStr]);
    byUser.set(name, list);
  }
  const result: Record<string, string[]> = {};
  for (const [name, entries] of byUser.entries()) {
    entries.sort((a, b) => a[0] - b[0]);
    for (let i = 0; i < entries.length; i++) {
      let j = i;
      while (j < entries.length && entries[j][0] - entries[i][0] <= 60) {
        j++;
      }
      if (j - i >= 3) {
        result[name] = entries.slice(i, j).map((e) => e[1]);
        break;
      }
    }
  }
  return result;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "hour_boundary_inclusive",
                            "args": [[
                                ["Paul", "1355"], ["Paul", "1315"], ["Paul", "1405"], ["Paul", "1320"],
                                ["John", "830"], ["John", "835"], ["John", "855"], ["John", "915"], ["John", "930"],
                                ["John", "1630"],
                            ]],
                            "expected": {
                                "Paul": ["1315", "1320", "1355", "1405"],
                                "John": ["830", "835", "855", "915", "930"],
                            },
                        },
                        {
                            "name": "just_over_60_minutes_not_flagged",
                            "args": [[["Alice", "855"], ["Alice", "920"], ["Alice", "956"]]],
                            "expected": {},
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "exact_60_min_across_hour",
                            "args": [[["Bob", "955"], ["Bob", "855"], ["Bob", "910"]]],
                            "expected": {"Bob": ["855", "910", "955"]},
                        },
                        {
                            "name": "earliest_window_chosen",
                            "args": [[
                                ["Eva", "1000"], ["Eva", "1010"], ["Eva", "1020"],
                                ["Eva", "1400"], ["Eva", "1405"], ["Eva", "1410"], ["Eva", "1415"],
                            ]],
                            "expected": {"Eva": ["1000", "1010", "1020"]},
                        },
                        {
                            "name": "midnight_timestamps",
                            "args": [[["Dan", "5"], ["Dan", "55"], ["Dan", "105"]]],
                            "expected": {"Dan": ["5", "55", "105"]},
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N)", "space": "O(N)"},
                    "hint_ladder": [
                        "First check how you compute the time difference between '855' and '955'—converting HHMM to minutes since midnight avoids base-60 bugs.",
                        "Group swipes by employee, sort each employee's timestamps, then use a sliding window from the earliest swipe.",
                        "For each start index `i`, advance `j` while `minutes[j] - minutes[i] <= 60`. Stop at the first `i` where `j - i >= 3`.",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Peak Simultaneous Occupancy Group",
                    "prompt_markdown_en": """### Problem Statement
Finally, security wants to know the **largest group of employees who were all present in the secure room at the exact same moment**, along with the earliest time interval `[start, end]` during which that peak group was concurrently inside.

You are given `intervals`, a list of valid stays `[employee_name, enter_min, exit_min]` (integers in minutes since midnight, with `enter_min < exit_min`). An employee is considered inside during the half-open interval `[enter_min, exit_min)`—so if Alice exits at minute `100` and Bob enters at minute `100`, they do **not** overlap.

Write `find_peak_occupancy(intervals)` (JS/TS: `findPeakOccupancy(intervals)`) returning an object:
`{"members": sorted_list_of_names, "window": [start_min, end_min]}`.

### Tie-Breaking & Constraints
- If multiple time windows share the same maximum number of concurrent employees, return the **earliest** window (smallest `start_min`).
- If `intervals` is empty, return `{"members": [], "window": []}`.
- An employee will not have overlapping intervals with themselves, though they may enter and exit multiple times per day.

### Example
```text
intervals = [
  ["Alice", 10, 50],
  ["Bob", 20, 40],
  ["Charlie", 30, 60],
  ["Dave", 40, 70]
]
Output: {"members": ["Alice", "Bob", "Charlie"], "window": [30, 40]}
```""",
                    "glossary_en": {
                        "half-open interval": "An interval [start, end) that includes start but excludes end.",
                        "sweep line": "An algorithmic technique that processes sorted start/end events chronologically.",
                    },
                    "reading_traps": [
                        "Half-open interval [enter, exit): exiting at T and entering at T do NOT overlap (process exits before enters at same timestamp)",
                        "Return the earliest peak window on ties",
                        "Empty input returns {'members': [], 'window': []}",
                    ],
                    "entry_function": {
                        "python": "find_peak_occupancy",
                        "javascript": "findPeakOccupancy",
                        "typescript": "findPeakOccupancy",
                    },
                    "starter_code": {
                        "python": """def find_peak_occupancy(intervals: list[list]) -> dict:
    # Write your solution here
    pass
""",
                        "javascript": """function findPeakOccupancy(intervals) {
  // Write your solution here
}
""",
                        "typescript": """function findPeakOccupancy(intervals: [string, number, number][]): { members: string[]; window: number[] } {
  // Write your solution here
  return { members: [], window: [] };
}
""",
                    },
                    "reference_solution": {
                        "python": """def find_peak_occupancy(intervals: list[list]) -> dict:
    if not intervals:
        return {"members": [], "window": []}
    events: dict[int, list[tuple[int, str]]] = {}
    for name, start, end in intervals:
        events.setdefault(start, []).append((1, name))
        events.setdefault(end, []).append((-1, name))
    times = sorted(events.keys())
    active = set()
    best_count = 0
    best_members: list[str] = []
    best_window: list[int] = []
    for idx, t in enumerate(times):
        for delta, name in events[t]:
            if delta == -1:
                active.discard(name)
        for delta, name in events[t]:
            if delta == 1:
                active.add(name)
        if idx + 1 < len(times) and len(active) > best_count:
            best_count = len(active)
            best_members = sorted(active)
            best_window = [t, times[idx + 1]]
    return {"members": best_members, "window": best_window}
""",
                        "javascript": """function findPeakOccupancy(intervals) {
  if (!intervals || intervals.length === 0) return { members: [], window: [] };
  const events = new Map();
  for (const [name, start, end] of intervals) {
    if (!events.has(start)) events.set(start, []);
    if (!events.has(end)) events.set(end, []);
    events.get(start).push([1, name]);
    events.get(end).push([-1, name]);
  }
  const times = [...events.keys()].sort((a, b) => a - b);
  const active = new Set();
  let bestCount = 0;
  let bestMembers = [];
  let bestWindow = [];
  for (let i = 0; i < times.length; i++) {
    const t = times[i];
    for (const [delta, name] of events.get(t)) {
      if (delta === -1) active.delete(name);
    }
    for (const [delta, name] of events.get(t)) {
      if (delta === 1) active.add(name);
    }
    if (i + 1 < times.length && active.size > bestCount) {
      bestCount = active.size;
      bestMembers = [...active].sort();
      bestWindow = [t, times[i + 1]];
    }
  }
  return { members: bestMembers, window: bestWindow };
}
""",
                        "typescript": """function findPeakOccupancy(intervals: [string, number, number][]): { members: string[]; window: number[] } {
  if (!intervals || intervals.length === 0) return { members: [], window: [] };
  const events = new Map<number, [number, string][]>();
  for (const [name, start, end] of intervals) {
    if (!events.has(start)) events.set(start, []);
    if (!events.has(end)) events.set(end, []);
    events.get(start)!.push([1, name]);
    events.get(end)!.push([-1, name]);
  }
  const times = [...events.keys()].sort((a, b) => a - b);
  const active = new Set<string>();
  let bestCount = 0;
  let bestMembers: string[] = [];
  let bestWindow: number[] = [];
  for (let i = 0; i < times.length; i++) {
    const t = times[i];
    for (const [delta, name] of events.get(t)!) {
      if (delta === -1) active.delete(name);
    }
    for (const [delta, name] of events.get(t)!) {
      if (delta === 1) active.add(name);
    }
    if (i + 1 < times.length && active.size > bestCount) {
      bestCount = active.size;
      bestMembers = [...active].sort();
      bestWindow = [t, times[i + 1]];
    }
  }
  return { members: bestMembers, window: bestWindow };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "basic_peak_overlap",
                            "args": [[["Alice", 10, 50], ["Bob", 20, 40], ["Charlie", 30, 60], ["Dave", 40, 70]]],
                            "expected": {"members": ["Alice", "Bob", "Charlie"], "window": [30, 40]},
                        },
                    ],
                    "hidden_tests": [
                        {"name": "empty_intervals", "args": [[]], "expected": {"members": [], "window": []}},
                        {
                            "name": "touching_endpoints_no_overlap",
                            "args": [[["A", 10, 20], ["B", 20, 30]]],
                            "expected": {"members": ["A"], "window": [10, 20]},
                        },
                    ],
                    "expected_complexity": {"time": "O(N log N + N * U log U)", "space": "O(N)"},
                    "hint_ladder": [
                        "Consider turning each interval into two sweep-line events: +1 enter at start and -1 exit at end.",
                        "Process all events occurring at the same timestamp together (exits first) before recording occupancy for [t_i, t_{i+1}).",
                        "Strictly update the peak only when `len(active) > best_count` so the earliest window naturally wins ties.",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # BACKEND 2 (Senior): API Gateway Rate Limiter & Hierarchical Quota Engine
    # =========================================================================
    {
        "slug": "backend-rate-limiter-senior",
        "title": "API Gateway Rate Limiter & Quota Engine",
        "domain": "backend",
        "level": "senior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "API Gateway Rate Limiter & Quota Engine",
            "domain": "backend",
            "level": "senior",
            "template_type": "standard_60",
            "summary_en": "Implement fixed-window, sliding-window, and multi-tenant hierarchical API rate limiting policies.",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Distributed Rate Limiting & Race Conditions",
                    "prompt_en": "If you deploy 20 stateless API gateway replicas behind a load balancer and back your sliding-window rate limiter with Redis, what race condition arises if each replica runs separate GET and INCR/ZADD commands, and how would you eliminate it?",
                    "key_points": [
                        "Check-then-act race condition lets concurrent requests exceed the quota",
                        "Redis Lua scripts execute atomically on a single thread",
                        "Trade-offs between token bucket, sliding window log, and sliding window counter",
                        "Memory footprint of storing every timestamp vs approximate counters",
                    ],
                    "follow_ups": [
                        "If Redis experiences a 3-second latency spike, would you fail-open or fail-closed for a public checkout API?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Idempotency Keys in Payment APIs",
                    "prompt_en": "A mobile client retries a POST /charges request after a network timeout, and both the original and retried requests reach your backend. Explain how you would design an idempotency mechanism so the customer is never double-charged.",
                    "key_points": [
                        "Client-generated UUID idempotency key in HTTP header",
                        "Unique DB constraint / lock on (user_id, idempotency_key)",
                        "Persist state (in_progress, completed) + serialized response payload",
                        "Validate payload hash to catch key reuse with different parameters",
                    ],
                    "follow_ups": [
                        "How long should you retain idempotency keys, and what HTTP status do you return while the first request is still in-flight?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Fixed-Window Per-User Rate Filter",
                    "prompt_markdown_en": """### Background
You are implementing the core request-filtering engine for a multi-tenant API gateway.

### Problem Statement
Given a chronologically sorted list of incoming requests `requests`, where each item is `[request_id, user_id, timestamp_sec]`, enforce a **fixed-window** limit: each user may have at most `limit` accepted requests within each aligned window `[k * window_sec, (k + 1) * window_sec)` (i.e., `bucket = timestamp_sec // window_sec`).

Write `filter_fixed_window(requests, limit, window_sec)` (JS/TS: `filterFixedWindow(requests, limit, windowSec)`) that returns the list of **accepted `request_id` strings** in their original arrival order.

### Constraints & Notes
- `window_sec > 0`, `limit >= 0`.
- If `limit == 0`, no requests are accepted.
- Requests arriving in different buckets do not affect one another, even if they are only 1 second apart (e.g., `t=59` and `t=60` with `window_sec=60`).""",
                    "glossary_en": {
                        "fixed-window": "Dividing time into disjoint static buckets based on floor(timestamp / window_size).",
                        "multi-tenant": "An architecture serving multiple isolated customer organizations from shared infrastructure.",
                    },
                    "reading_traps": [
                        "Aligned window buckets via integer division timestamp // window_sec",
                        "limit == 0 must reject everything",
                        "Return request_id strings in arrival order",
                    ],
                    "entry_function": {
                        "python": "filter_fixed_window",
                        "javascript": "filterFixedWindow",
                        "typescript": "filterFixedWindow",
                    },
                    "starter_code": {
                        "python": """def filter_fixed_window(requests: list[list], limit: int, window_sec: int) -> list[str]:
    # Write your solution here
    pass
""",
                        "javascript": """function filterFixedWindow(requests, limit, windowSec) {
  // Write your solution here
}
""",
                        "typescript": """function filterFixedWindow(requests: [string, string, number][], limit: number, windowSec: number): string[] {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def filter_fixed_window(requests: list[list], limit: int, window_sec: int) -> list[str]:
    if limit <= 0:
        return []
    counts: dict[tuple[str, int], int] = {}
    accepted: list[str] = []
    for req_id, user_id, ts in requests:
        bucket = ts // window_sec
        key = (user_id, bucket)
        cur = counts.get(key, 0)
        if cur < limit:
            counts[key] = cur + 1
            accepted.append(req_id)
    return accepted
""",
                        "javascript": """function filterFixedWindow(requests, limit, windowSec) {
  if (limit <= 0) return [];
  const counts = new Map();
  const accepted = [];
  for (const [reqId, userId, ts] of requests) {
    const bucket = Math.floor(ts / windowSec);
    const key = `${userId}:${bucket}`;
    const cur = counts.get(key) || 0;
    if (cur < limit) {
      counts.set(key, cur + 1);
      accepted.push(reqId);
    }
  }
  return accepted;
}
""",
                        "typescript": """function filterFixedWindow(requests: [string, string, number][], limit: number, windowSec: number): string[] {
  if (limit <= 0) return [];
  const counts = new Map<string, number>();
  const accepted: string[] = [];
  for (const [reqId, userId, ts] of requests) {
    const bucket = Math.floor(ts / windowSec);
    const key = `${userId}:${bucket}`;
    const cur = counts.get(key) ?? 0;
    if (cur < limit) {
      counts.set(key, cur + 1);
      accepted.push(reqId);
    }
  }
  return accepted;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "bucket_boundary_reset",
                            "args": [[["r1", "u1", 58], ["r2", "u1", 59], ["r3", "u1", 59], ["r4", "u1", 60]], 2, 60],
                            "expected": ["r1", "r2", "r4"],
                        },
                    ],
                    "hidden_tests": [
                        {"name": "zero_limit", "args": [[["r1", "u1", 10]], 0, 60], "expected": []},
                        {
                            "name": "independent_users",
                            "args": [[["r1", "u1", 1], ["r2", "u2", 2], ["r3", "u1", 3], ["r4", "u2", 4]], 1, 10],
                            "expected": ["r1", "r2"],
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Compute the bucket ID using `ts // window_sec`.",
                        "Use a hash map keyed by `(user_id, bucket)` to count accepted requests.",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Exact Sliding-Window Rate Limiter",
                    "prompt_markdown_en": """### Problem Statement
Fixed windows allow double-burst traffic across bucket boundaries (e.g., `t=59` and `t=60`). Upgrade the filter to a **sliding-window log** policy.

Write `filter_sliding_window(requests, limit, window_sec)` (JS/TS: `filterSlidingWindow(requests, limit, windowSec)`):
- A request from `user_id` at timestamp `t` is accepted if the user has **fewer than `limit` previously accepted requests** in the half-open lookback interval `(t - window_sec, t]` (meaning any prior accepted request with timestamp `<= t - window_sec` has expired).
- **Important**: Rejected requests do **NOT** consume quota and must **NOT** be added to the user's sliding window log.

### Example
```text
requests = [["r1","u1",0], ["r2","u1",30], ["r3","u1",45], ["r4","u1",60]]
limit = 2, window_sec = 60
- r1 (t=0): accepted [0]
- r2 (t=30): accepted [0, 30]
- r3 (t=45): 2 in (-15, 45] -> REJECTED (log stays [0, 30])
- r4 (t=60): t=0 expired (0 <= 60-60), only [30] remains -> ACCEPTED
Output: ["r1", "r2", "r4"]
```""",
                    "glossary_en": {
                        "sliding-window log": "Tracking exact timestamps of accepted events and evicting entries older than the window.",
                    },
                    "reading_traps": [
                        "Lookback interval is (t - window_sec, t], so timestamp == t - window_sec IS expired",
                        "Rejected requests must NOT be appended to the window log",
                    ],
                    "entry_function": {
                        "python": "filter_sliding_window",
                        "javascript": "filterSlidingWindow",
                        "typescript": "filterSlidingWindow",
                    },
                    "starter_code": {
                        "python": """from collections import deque

def filter_sliding_window(requests: list[list], limit: int, window_sec: int) -> list[str]:
    # Write your solution here
    pass
""",
                        "javascript": """function filterSlidingWindow(requests, limit, windowSec) {
  // Write your solution here
}
""",
                        "typescript": """function filterSlidingWindow(requests: [string, string, number][], limit: number, windowSec: number): string[] {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """from collections import deque

def filter_sliding_window(requests: list[list], limit: int, window_sec: int) -> list[str]:
    if limit <= 0:
        return []
    logs: dict[str, deque[int]] = {}
    accepted: list[str] = []
    for req_id, user_id, ts in requests:
        q = logs.setdefault(user_id, deque())
        cutoff = ts - window_sec
        while q and q[0] <= cutoff:
            q.popleft()
        if len(q) < limit:
            q.append(ts)
            accepted.append(req_id)
    return accepted
""",
                        "javascript": """function filterSlidingWindow(requests, limit, windowSec) {
  if (limit <= 0) return [];
  const logs = new Map();
  const accepted = [];
  for (const [reqId, userId, ts] of requests) {
    if (!logs.has(userId)) logs.set(userId, []);
    const q = logs.get(userId);
    const cutoff = ts - windowSec;
    while (q.length > 0 && q[0] <= cutoff) {
      q.shift();
    }
    if (q.length < limit) {
      q.push(ts);
      accepted.push(reqId);
    }
  }
  return accepted;
}
""",
                        "typescript": """function filterSlidingWindow(requests: [string, string, number][], limit: number, windowSec: number): string[] {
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
    while (q.length > 0 && q[0] <= cutoff) {
      q.shift();
    }
    if (q.length < limit) {
      q.push(ts);
      accepted.push(reqId);
    }
  }
  return accepted;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "sliding_expiry_and_rejected_not_counted",
                            "args": [[["r1", "u1", 0], ["r2", "u1", 30], ["r3", "u1", 45], ["r4", "u1", 60]], 2, 60],
                            "expected": ["r1", "r2", "r4"],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "same_timestamp_burst",
                            "args": [[["r1", "u1", 10], ["r2", "u1", 10], ["r3", "u1", 10]], 2, 5],
                            "expected": ["r1", "r2"],
                        },
                        {
                            "name": "exact_boundary_still_active",
                            "args": [[["r1", "u1", 10], ["r2", "u1", 19], ["r3", "u1", 20]], 1, 10],
                            "expected": ["r1", "r3"],
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Maintain a FIFO queue/deque of accepted timestamps per user.",
                        "Before checking `len(queue) < limit`, evict all timestamps `<= ts - window_sec` from the front.",
                        "Only append `ts` when the request is actually accepted.",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Hierarchical Tenant & User Quotas",
                    "prompt_markdown_en": """### Problem Statement
Enterprise customers share a tenant-wide quota across all their users. Each incoming request is now `[request_id, tenant_id, user_id, timestamp_sec]` (sorted chronologically).

Write `filter_hierarchical_quota(requests, user_limit, tenant_limit, window_sec)` (JS/TS: `filterHierarchicalQuota(requests, userLimit, tenantLimit, windowSec)`):
- A request is accepted **if and only if**:
  1. `user_id` has fewer than `user_limit` accepted requests in `(t - window_sec, t]`, **AND**
  2. `tenant_id` has fewer than `tenant_limit` accepted requests in `(t - window_sec, t]`.
- **Atomicity Rule**: If a request is rejected by **either** limit, **neither** the user's log nor the tenant's log is updated.
- Note: A `user_id` is scoped globally or uniquely per tenant; track user quota by `(tenant_id, user_id)` to prevent cross-tenant collision!""",
                    "glossary_en": {
                        "atomicity": "All-or-nothing behavior: both quotas are updated together, or neither is modified.",
                    },
                    "reading_traps": [
                        "Atomic check: check BOTH user and tenant windows before mutating either log",
                        "Scope user key by (tenant_id, user_id) in case two tenants have a user named 'admin'",
                    ],
                    "entry_function": {
                        "python": "filter_hierarchical_quota",
                        "javascript": "filterHierarchicalQuota",
                        "typescript": "filterHierarchicalQuota",
                    },
                    "starter_code": {
                        "python": """from collections import deque

def filter_hierarchical_quota(requests: list[list], user_limit: int, tenant_limit: int, window_sec: int) -> list[str]:
    # Write your solution here
    pass
""",
                        "javascript": """function filterHierarchicalQuota(requests, userLimit, tenantLimit, windowSec) {
  // Write your solution here
}
""",
                        "typescript": """function filterHierarchicalQuota(requests: [string, string, string, number][], userLimit: number, tenantLimit: number, windowSec: number): string[] {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """from collections import deque

def filter_hierarchical_quota(requests: list[list], user_limit: int, tenant_limit: int, window_sec: int) -> list[str]:
    if user_limit <= 0 or tenant_limit <= 0:
        return []
    user_logs: dict[tuple[str, str], deque[int]] = {}
    tenant_logs: dict[str, deque[int]] = {}
    accepted: list[str] = []
    for req_id, tenant_id, user_id, ts in requests:
        cutoff = ts - window_sec
        uq = user_logs.setdefault((tenant_id, user_id), deque())
        tq = tenant_logs.setdefault(tenant_id, deque())
        while uq and uq[0] <= cutoff:
            uq.popleft()
        while tq and tq[0] <= cutoff:
            tq.popleft()
        if len(uq) < user_limit and len(tq) < tenant_limit:
            uq.append(ts)
            tq.append(ts)
            accepted.append(req_id)
    return accepted
""",
                        "javascript": """function filterHierarchicalQuota(requests, userLimit, tenantLimit, windowSec) {
  if (userLimit <= 0 || tenantLimit <= 0) return [];
  const userLogs = new Map();
  const tenantLogs = new Map();
  const accepted = [];
  for (const [reqId, tenantId, userId, ts] of requests) {
    const cutoff = ts - windowSec;
    const uKey = `${tenantId}::${userId}`;
    if (!userLogs.has(uKey)) userLogs.set(uKey, []);
    if (!tenantLogs.has(tenantId)) tenantLogs.set(tenantId, []);
    const uq = userLogs.get(uKey);
    const tq = tenantLogs.get(tenantId);
    while (uq.length && uq[0] <= cutoff) uq.shift();
    while (tq.length && tq[0] <= cutoff) tq.shift();
    if (uq.length < userLimit && tq.length < tenantLimit) {
      uq.push(ts);
      tq.push(ts);
      accepted.push(reqId);
    }
  }
  return accepted;
}
""",
                        "typescript": """function filterHierarchicalQuota(requests: [string, string, string, number][], userLimit: number, tenantLimit: number, windowSec: number): string[] {
  if (userLimit <= 0 || tenantLimit <= 0) return [];
  const userLogs = new Map<string, number[]>();
  const tenantLogs = new Map<string, number[]>();
  const accepted: string[] = [];
  for (const [reqId, tenantId, userId, ts] of requests) {
    const cutoff = ts - windowSec;
    const uKey = `${tenantId}::${userId}`;
    if (!userLogs.has(uKey)) userLogs.set(uKey, []);
    if (!tenantLogs.has(tenantId)) tenantLogs.set(tenantId, []);
    const uq = userLogs.get(uKey)!;
    const tq = tenantLogs.get(tenantId)!;
    while (uq.length && uq[0] <= cutoff) uq.shift();
    while (tq.length && tq[0] <= cutoff) tq.shift();
    if (uq.length < userLimit && tq.length < tenantLimit) {
      uq.push(ts);
      tq.push(ts);
      accepted.push(reqId);
    }
  }
  return accepted;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "tenant_cap_rejects_without_burning_user_quota",
                            "args": [[
                                ["r1", "t1", "u1", 0], ["r2", "t1", "u1", 1],
                                ["r3", "t1", "u2", 2], ["r4", "t1", "u2", 3],
                                ["r5", "t1", "u2", 11],
                            ], 2, 3, 10],
                            "expected": ["r1", "r2", "r3", "r5"],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "same_username_different_tenants",
                            "args": [[["r1", "t1", "admin", 0], ["r2", "t2", "admin", 1]], 1, 5, 60],
                            "expected": ["r1", "r2"],
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Evict expired timestamps from both the user deque and tenant deque first.",
                        "Only push `ts` to BOTH deques after verifying both limits are satisfied.",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # BACKEND 3 (Junior): Service Dependency & Build Pipeline Resolver
    # =========================================================================
    {
        "slug": "backend-build-graph-junior",
        "title": "Service Dependency & Build Pipeline Resolver",
        "domain": "backend",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Service Dependency & Build Pipeline Resolver",
            "domain": "backend",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Analyze microservice dependency DAGs to locate base libraries, compute deterministic build orders, and group parallel stages.",
            "supported_languages": ["python", "javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "REST API Design & HTTP Status Codes",
                    "prompt_en": "You are designing a REST API endpoint that triggers an asynchronous build pipeline taking 2 minutes. Which HTTP method and status code should you return immediately, and how should clients check the build progress without overloading the server?",
                    "key_points": [
                        "POST /builds returning 202 Accepted with a job/task ID and status URL",
                        "Polling with backoff, SSE, or webhooks instead of blocking a 2-minute HTTP connection",
                        "Proper use of 400 vs 404 vs 409 vs 429 status codes",
                    ],
                    "follow_ups": [
                        "What is the difference between PUT and PATCH, and which one is guaranteed to be idempotent?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Hash Map vs Sorted Array Trade-offs",
                    "prompt_en": "Explain when you would prefer a hash map over a sorted array with binary search for in-memory lookups, and describe what happens to hash map performance when many keys suffer hash collisions.",
                    "key_points": [
                        "O(1) average lookup vs O(log N) lookup with O(1) memory overhead & range queries",
                        "Collision degradation to O(N) worst case (or O(log N) with tree buckets)",
                        "Resizing/rehashing latency spikes",
                    ],
                    "follow_ups": [
                        "How does memory locality affect small array scans compared to hash maps?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Base Libraries & Top-Level Services",
                    "prompt_markdown_en": """### Background
Our monorepo defines build dependencies as directed edges `[service, dependency]`, meaning `service` **depends on** `dependency` (so `dependency` must be built before `service`).

### Problem Statement
Given a list of all `services` and a list of `dependencies` pairs `[service, dep]`, write `find_base_and_top(services, dependencies)` (JS/TS: `findBaseAndTop(services, dependencies)`) returning `[base_libs, top_services]`:
1. `base_libs`: sorted list of services that have **no dependencies** (they depend on nothing).
2. `top_services`: sorted list of services that **no other service depends on**.

### Notes
- A completely isolated service (neither depends on anything nor is depended upon) appears in **both** lists.
- Every service referenced in `dependencies` is guaranteed to exist in `services`.""",
                    "glossary_en": {
                        "directed edge": "A one-way connection from a source node to a target node in a graph.",
                        "monorepo": "A single version-controlled repository storing multiple services or libraries.",
                    },
                    "reading_traps": [
                        "Edge direction: [service, dep] means service depends on dep",
                        "Isolated services belong in BOTH base_libs and top_services",
                        "Both output lists must be sorted alphabetically",
                    ],
                    "entry_function": {
                        "python": "find_base_and_top",
                        "javascript": "findBaseAndTop",
                        "typescript": "findBaseAndTop",
                    },
                    "starter_code": {
                        "python": """def find_base_and_top(services: list[str], dependencies: list[list[str]]) -> list[list[str]]:
    # Write your solution here
    pass
""",
                        "javascript": """function findBaseAndTop(services, dependencies) {
  // Write your solution here
}
""",
                        "typescript": """function findBaseAndTop(services: string[], dependencies: [string, string][]): [string[], string[]] {
  // Write your solution here
  return [[], []];
}
""",
                    },
                    "reference_solution": {
                        "python": """def find_base_and_top(services: list[str], dependencies: list[list[str]]) -> list[list[str]]:
    has_dep = set()
    is_depended_on = set()
    for svc, dep in dependencies:
        has_dep.add(svc)
        is_depended_on.add(dep)
    base_libs = sorted(s for s in services if s not in has_dep)
    top_services = sorted(s for s in services if s not in is_depended_on)
    return [base_libs, top_services]
""",
                        "javascript": """function findBaseAndTop(services, dependencies) {
  const hasDep = new Set();
  const isDependedOn = new Set();
  for (const [svc, dep] of dependencies) {
    hasDep.add(svc);
    isDependedOn.add(dep);
  }
  const baseLibs = services.filter((s) => !hasDep.has(s)).sort();
  const topServices = services.filter((s) => !isDependedOn.has(s)).sort();
  return [baseLibs, topServices];
}
""",
                        "typescript": """function findBaseAndTop(services: string[], dependencies: [string, string][]): [string[], string[]] {
  const hasDep = new Set<string>();
  const isDependedOn = new Set<string>();
  for (const [svc, dep] of dependencies) {
    hasDep.add(svc);
    isDependedOn.add(dep);
  }
  const baseLibs = services.filter((s) => !hasDep.has(s)).sort();
  const topServices = services.filter((s) => !isDependedOn.has(s)).sort();
  return [baseLibs, topServices];
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "basic_with_isolated",
                            "args": [["api", "auth", "core", "worker", "docs"], [["api", "auth"], ["auth", "core"], ["worker", "core"]]],
                            "expected": [["core", "docs"], ["api", "docs", "worker"]],
                        },
                    ],
                    "hidden_tests": [
                        {"name": "no_dependencies", "args": [["b", "a"], []], "expected": [["a", "b"], ["a", "b"]]},
                    ],
                    "expected_complexity": {"time": "O(V log V + E)", "space": "O(V)"},
                    "hint_ladder": [
                        "Track two sets: services that appear as the first element (have a dependency) and services that appear as the second element (are depended on).",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Deterministic Build Order",
                    "prompt_markdown_en": """### Problem Statement
Compute a valid single-threaded build order so that every `dep` is built **before** any `service` that depends on it.

Write `resolve_build_order(services, dependencies)` (JS/TS: `resolveBuildOrder(services, dependencies)`):
- Whenever multiple services are ready to be built simultaneously (all their dependencies are already built), always pick the **alphabetically smallest** service name first.
- If a circular dependency makes a valid build impossible, return an empty list `[]`.
- Duplicate `[service, dep]` edges may appear in `dependencies` and should be deduplicated.""",
                    "glossary_en": {
                        "topological sort": "A linear ordering of directed graph nodes where every dependency comes before its dependents.",
                    },
                    "reading_traps": [
                        "Always pick alphabetically smallest ready service (min-heap / priority queue, not plain FIFO queue)",
                        "Duplicate dependency edges must not double-count in-degree",
                        "Return [] when a cycle exists",
                    ],
                    "entry_function": {
                        "python": "resolve_build_order",
                        "javascript": "resolveBuildOrder",
                        "typescript": "resolveBuildOrder",
                    },
                    "starter_code": {
                        "python": """import heapq

def resolve_build_order(services: list[str], dependencies: list[list[str]]) -> list[str]:
    # Write your solution here
    pass
""",
                        "javascript": """function resolveBuildOrder(services, dependencies) {
  // Write your solution here
}
""",
                        "typescript": """function resolveBuildOrder(services: string[], dependencies: [string, string][]): string[] {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """import heapq

def resolve_build_order(services: list[str], dependencies: list[list[str]]) -> list[str]:
    adj: dict[str, set[str]] = {s: set() for s in services}
    indeg: dict[str, int] = {s: 0 for s in services}
    for svc, dep in dependencies:
        if svc not in adj[dep]:
            adj[dep].add(svc)
            indeg[svc] += 1
    heap = [s for s in services if indeg[s] == 0]
    heapq.heapify(heap)
    order: list[str] = []
    while heap:
        cur = heapq.heappop(heap)
        order.append(cur)
        for nxt in adj[cur]:
            indeg[nxt] -= 1
            if indeg[nxt] == 0:
                heapq.heappush(heap, nxt)
    return order if len(order) == len(services) else []
""",
                        "javascript": """function resolveBuildOrder(services, dependencies) {
  const adj = new Map(services.map((s) => [s, new Set()]));
  const indeg = new Map(services.map((s) => [s, 0]));
  for (const [svc, dep] of dependencies) {
    if (!adj.get(dep).has(svc)) {
      adj.get(dep).add(svc);
      indeg.set(svc, indeg.get(svc) + 1);
    }
  }
  const ready = services.filter((s) => indeg.get(s) === 0).sort();
  const order = [];
  while (ready.length > 0) {
    const cur = ready.shift();
    order.push(cur);
    for (const nxt of adj.get(cur)) {
      indeg.set(nxt, indeg.get(nxt) - 1);
      if (indeg.get(nxt) === 0) {
        ready.push(nxt);
        ready.sort();
      }
    }
  }
  return order.length === services.length ? order : [];
}
""",
                        "typescript": """function resolveBuildOrder(services: string[], dependencies: [string, string][]): string[] {
  const adj = new Map<string, Set<string>>(services.map((s) => [s, new Set()]));
  const indeg = new Map<string, number>(services.map((s) => [s, 0]));
  for (const [svc, dep] of dependencies) {
    if (!adj.get(dep)!.has(svc)) {
      adj.get(dep)!.add(svc);
      indeg.set(svc, indeg.get(svc)! + 1);
    }
  }
  const ready = services.filter((s) => indeg.get(s) === 0).sort();
  const order: string[] = [];
  while (ready.length > 0) {
    const cur = ready.shift()!;
    order.push(cur);
    for (const nxt of adj.get(cur)!) {
      const nextDeg = indeg.get(nxt)! - 1;
      indeg.set(nxt, nextDeg);
      if (nextDeg === 0) {
        ready.push(nxt);
        ready.sort();
      }
    }
  }
  return order.length === services.length ? order : [];
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "alphabetical_tie_break",
                            "args": [["web", "api", "auth", "core", "utils"], [["web", "api"], ["api", "auth"], ["auth", "core"], ["api", "utils"]]],
                            "expected": ["core", "auth", "utils", "api", "web"],
                        },
                    ],
                    "hidden_tests": [
                        {"name": "cycle_returns_empty", "args": [["a", "b"], [["a", "b"], ["b", "a"]]], "expected": []},
                        {"name": "duplicate_edges_handled", "args": [["a", "b"], [["a", "b"], ["a", "b"]]], "expected": ["b", "a"]},
                    ],
                    "expected_complexity": {"time": "O((V + E) log V)", "space": "O(V + E)"},
                    "hint_ladder": [
                        "Use Kahn's topological sort algorithm with edge direction `dep -> svc`.",
                        "Use a min-heap (or sorted ready list) so the alphabetically smallest ready node is always chosen next.",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Parallel Build Stages",
                    "prompt_markdown_en": """### Problem Statement
Our CI cluster can run unlimited independent builds in parallel. Group the services into the **minimum number of sequential build stages** (waves):
- Stage 0 contains all services with zero dependencies.
- Stage `k` contains all services whose dependencies were all completed in earlier stages `< k`.
- Sort service names alphabetically within each stage.
- If a cycle exists, return `[]`.""",
                    "glossary_en": {
                        "wave / stage": "A batch of independent tasks executed concurrently before the next batch begins.",
                    },
                    "reading_traps": [
                        "Process an entire wave snapshot before unlocking the next wave",
                        "Sort each stage alphabetically",
                    ],
                    "entry_function": {
                        "python": "compute_parallel_stages",
                        "javascript": "computeParallelStages",
                        "typescript": "computeParallelStages",
                    },
                    "starter_code": {
                        "python": """def compute_parallel_stages(services: list[str], dependencies: list[list[str]]) -> list[list[str]]:
    # Write your solution here
    pass
""",
                        "javascript": """function computeParallelStages(services, dependencies) {
  // Write your solution here
}
""",
                        "typescript": """function computeParallelStages(services: string[], dependencies: [string, string][]): string[][] {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "python": """def compute_parallel_stages(services: list[str], dependencies: list[list[str]]) -> list[list[str]]:
    adj: dict[str, set[str]] = {s: set() for s in services}
    indeg: dict[str, int] = {s: 0 for s in services}
    for svc, dep in dependencies:
        if svc not in adj[dep]:
            adj[dep].add(svc)
            indeg[svc] += 1
    current = sorted(s for s in services if indeg[s] == 0)
    stages: list[list[str]] = []
    built = 0
    while current:
        stages.append(current)
        built += len(current)
        nxt_stage = []
        for cur in current:
            for nxt in adj[cur]:
                indeg[nxt] -= 1
                if indeg[nxt] == 0:
                    nxt_stage.append(nxt)
        current = sorted(nxt_stage)
    return stages if built == len(services) else []
""",
                        "javascript": """function computeParallelStages(services, dependencies) {
  const adj = new Map(services.map((s) => [s, new Set()]));
  const indeg = new Map(services.map((s) => [s, 0]));
  for (const [svc, dep] of dependencies) {
    if (!adj.get(dep).has(svc)) {
      adj.get(dep).add(svc);
      indeg.set(svc, indeg.get(svc) + 1);
    }
  }
  let current = services.filter((s) => indeg.get(s) === 0).sort();
  const stages = [];
  let built = 0;
  while (current.length > 0) {
    stages.push(current);
    built += current.length;
    const nextStage = [];
    for (const cur of current) {
      for (const nxt of adj.get(cur)) {
        const d = indeg.get(nxt) - 1;
        indeg.set(nxt, d);
        if (d === 0) nextStage.push(nxt);
      }
    }
    current = nextStage.sort();
  }
  return built === services.length ? stages : [];
}
""",
                        "typescript": """function computeParallelStages(services: string[], dependencies: [string, string][]): string[][] {
  const adj = new Map<string, Set<string>>(services.map((s) => [s, new Set()]));
  const indeg = new Map<string, number>(services.map((s) => [s, 0]));
  for (const [svc, dep] of dependencies) {
    if (!adj.get(dep)!.has(svc)) {
      adj.get(dep)!.add(svc);
      indeg.set(svc, indeg.get(svc)! + 1);
    }
  }
  let current = services.filter((s) => indeg.get(s) === 0).sort();
  const stages: string[][] = [];
  let built = 0;
  while (current.length > 0) {
    stages.push(current);
    built += current.length;
    const nextStage: string[] = [];
    for (const cur of current) {
      for (const nxt of adj.get(cur)!) {
        const d = indeg.get(nxt)! - 1;
        indeg.set(nxt, d);
        if (d === 0) nextStage.push(nxt);
      }
    }
    current = nextStage.sort();
  }
  return built === services.length ? stages : [];
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "three_waves",
                            "args": [["web", "api", "auth", "core", "utils"], [["web", "api"], ["api", "auth"], ["auth", "core"], ["api", "utils"]]],
                            "expected": [["core", "utils"], ["auth"], ["api"], ["web"]],
                        },
                    ],
                    "hidden_tests": [
                        {"name": "cycle_parallel", "args": [["a", "b", "c"], [["a", "b"], ["b", "a"]]], "expected": []},
                    ],
                    "expected_complexity": {"time": "O(V log V + E)", "space": "O(V + E)"},
                    "hint_ladder": [
                        "Use level-by-level BFS (Kahn's algorithm) where each loop iteration consumes all currently ready nodes as one wave.",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # FRONTEND 1 (Mid): Async Request Pool, Retry & Deduplication Client
    # =========================================================================
    {
        "slug": "frontend-async-pool-mid",
        "title": "Async Request Pool & Deduplication Client",
        "domain": "frontend",
        "level": "mid",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Async Request Pool & Deduplication Client",
            "domain": "frontend",
            "level": "mid",
            "template_type": "standard_60",
            "summary_en": "Build a browser-grade async concurrency limiter, retry runner, and in-flight deduplicating cache client in JavaScript/TypeScript.",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "JavaScript Event Loop: Microtasks vs Macrotasks",
                    "prompt_en": "Walk through the execution order when a click handler schedules a `setTimeout(fn, 0)`, resolves a `Promise.then(...)`, and requests a `requestAnimationFrame(...)`. Why can an infinite chain of resolved Promises freeze the browser UI?",
                    "key_points": [
                        "Synchronous call stack drains first, then the entire microtask queue (Promise callbacks) drains before rendering or macrotasks",
                        "setTimeout is a macrotask scheduled for a subsequent event loop turn",
                        "Infinite microtasks starve the rendering pipeline and user input events",
                    ],
                    "follow_ups": [
                        "How does `queueMicrotask` differ from `Promise.resolve().then(...)`?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "React Rendering Performance & State Design",
                    "prompt_en": "A dashboard page renders a table with 2,000 rows plus a live search input. Typing in the input feels laggy on every keystroke. How would you diagnose the bottleneck and what specific optimizations would you apply?",
                    "key_points": [
                        "Profile with React DevTools Profiler / Chrome Performance tab first",
                        "Colocate input state or use `useDeferredValue` / `useTransition` to keep typing responsive",
                        "List virtualization (windowing) so only visible rows mount in the DOM",
                        "Memoize expensive derived filters and avoid creating unstable inline references where beneficial",
                    ],
                    "follow_ups": [
                        "When can overusing `React.memo` or `useMemo` actually hurt performance or readability?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Concurrency-Limited Async Pool",
                    "prompt_markdown_en": """### Background
Browsers limit concurrent HTTP connections per origin, and firing 50 API calls simultaneously via `Promise.all` can overwhelm both the UI thread and backend APIs.

### Problem Statement
Implement `async function runWithConcurrency(tasks, limit)`:
- `tasks` is an array of zero-argument async factory functions: `() => Promise<T>`.
- `limit` is a positive integer representing the **maximum number of tasks allowed to execute concurrently**.
- Start the next queued task immediately as soon as any active task finishes (do **not** wait for an entire batch of size `limit` to complete!).
- Return a Promise resolving to an array of results in the **exact original order** of `tasks`, even if later tasks finish faster than earlier ones.
- If `tasks` is empty, immediately resolve to `[]`. If any task rejects, reject the returned Promise with that error.

### Example
```js
const tasks = [
  () => delay(40, "A"),
  () => delay(10, "B"),
  () => delay(10, "C"),
];
// With limit = 2: A & B start together -> B finishes at 10ms -> C starts immediately at 10ms ->
// Result is still ["A", "B", "C"]!
```""",
                    "glossary_en": {
                        "factory function": "A function that creates and starts a Promise only when invoked, rather than immediately on array construction.",
                        "worker pool": "A fixed number of concurrent worker loops pulling pending tasks from a shared index.",
                    },
                    "reading_traps": [
                        "Preserve original task index ordering (do NOT push results in completion order)",
                        "Start next task immediately when any slot frees up (NOT chunked Promise.all batches)",
                        "Handle tasks.length === 0 and limit > tasks.length gracefully",
                    ],
                    "entry_function": {
                        "javascript": "runWithConcurrency",
                        "typescript": "runWithConcurrency",
                    },
                    "starter_code": {
                        "javascript": """async function runWithConcurrency(tasks, limit) {
  // Write your solution here
}

// Quick local sanity test
(async () => {
  const delay = (ms, val) => new Promise((r) => setTimeout(() => r(val), ms));
  const out = await runWithConcurrency([
    () => delay(30, "A"),
    () => delay(10, "B"),
    () => delay(10, "C"),
  ], 2);
  console.log(out);
})();
""",
                        "typescript": """async function runWithConcurrency<T>(tasks: Array<() => Promise<T>>, limit: number): Promise<T[]> {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """async function runWithConcurrency(tasks, limit) {
  if (!tasks || tasks.length === 0) return [];
  const results = new Array(tasks.length);
  let nextIndex = 0;
  const workerCount = Math.min(Math.max(1, limit), tasks.length);

  async function worker() {
    while (nextIndex < tasks.length) {
      const idx = nextIndex++;
      results[idx] = await tasks[idx]();
    }
  }

  await Promise.all(Array.from({ length: workerCount }, () => worker()));
  return results;
}
""",
                        "typescript": """async function runWithConcurrency<T>(tasks: Array<() => Promise<T>>, limit: number): Promise<T[]> {
  if (!tasks || tasks.length === 0) return [];
  const results: T[] = new Array(tasks.length);
  let nextIndex = 0;
  const workerCount = Math.min(Math.max(1, limit), tasks.length);

  async function worker(): Promise<void> {
    while (nextIndex < tasks.length) {
      const idx = nextIndex++;
      results[idx] = await tasks[idx]();
    }
  }

  await Promise.all(Array.from({ length: workerCount }, () => worker()));
  return results;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "preserves_order_and_respects_concurrency_limit",
                            "mode": "script",
                            "expected": {"results": ["A", "B", "C", "D"], "maxActive": 2},
                            "script_by_language": {
                                "javascript": """
let active = 0, maxActive = 0;
const makeTask = (ms, val) => async () => {
  active++;
  maxActive = Math.max(maxActive, active);
  await new Promise((r) => setTimeout(r, ms));
  active--;
  return val;
};
const results = await runWithConcurrency([
  makeTask(40, "A"), makeTask(10, "B"), makeTask(10, "C"), makeTask(15, "D")
], 2);
return { results, maxActive };
""",
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "empty_tasks_array",
                            "mode": "script",
                            "expected": [],
                            "script_by_language": {"javascript": "return await runWithConcurrency([], 3);"},
                        },
                        {
                            "name": "limit_larger_than_tasks",
                            "mode": "script",
                            "expected": [1, 2],
                            "script_by_language": {
                                "javascript": "return await runWithConcurrency([async () => 1, async () => 2], 10);"
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Avoid splitting into chunks with `Promise.all`—if one slow task blocks a chunk, concurrency drops to 1.",
                        "Spawn `Math.min(limit, tasks.length)` async worker loops sharing a mutable `nextIndex` counter.",
                        "Each worker captures `const idx = nextIndex++`, awaits `tasks[idx]()`, and writes into `results[idx]`.",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Resilient Concurrency Pool with Retries",
                    "prompt_markdown_en": """### Problem Statement
Network calls in frontend apps fail transiently. Enhance the pool into `async function runWithRetry(tasks, limit, maxRetries)`:
- Enforce the same concurrency `limit` and original result ordering.
- If a task rejects, retry that task up to `maxRetries` additional times (so total attempts = `1 + maxRetries`).
- **Error Isolation**: A permanently failing task must **NOT** reject the whole batch. Instead, return an array of settlement objects matching `Promise.allSettled` style:
  - Success: `{ status: "fulfilled", value, attempts }`
  - Failure after exhausting retries: `{ status: "rejected", reason: String(err.message || err), attempts }`
- `attempts` is the exact number of times that task was invoked (e.g., `1` if it succeeded on the first try).""",
                    "glossary_en": {
                        "transient failure": "A temporary error (such as a dropped packet) that may succeed if retried.",
                        "error isolation": "Preventing one failed item from aborting the rest of a concurrent batch.",
                    },
                    "reading_traps": [
                        "Total attempts = 1 + maxRetries (maxRetries = 2 means up to 3 calls)",
                        "Never reject the outer Promise; return fulfilled/rejected descriptors",
                        "Track exact `attempts` count per task",
                    ],
                    "entry_function": {
                        "javascript": "runWithRetry",
                        "typescript": "runWithRetry",
                    },
                    "starter_code": {
                        "javascript": """async function runWithRetry(tasks, limit, maxRetries) {
  // Write your solution here
}
""",
                        "typescript": """async function runWithRetry<T>(tasks: Array<() => Promise<T>>, limit: number, maxRetries: number): Promise<any[]> {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """async function runWithRetry(tasks, limit, maxRetries) {
  if (!tasks || tasks.length === 0) return [];
  const results = new Array(tasks.length);
  let nextIndex = 0;
  const workerCount = Math.min(Math.max(1, limit), tasks.length);

  async function runOne(fn) {
    let attempts = 0;
    let lastErr;
    while (attempts <= maxRetries) {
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
      reason: String(lastErr && lastErr.message ? lastErr.message : lastErr),
      attempts,
    };
  }

  async function worker() {
    while (nextIndex < tasks.length) {
      const idx = nextIndex++;
      results[idx] = await runOne(tasks[idx]);
    }
  }

  await Promise.all(Array.from({ length: workerCount }, () => worker()));
  return results;
}
""",
                        "typescript": """async function runWithRetry<T>(tasks: Array<() => Promise<T>>, limit: number, maxRetries: number): Promise<any[]> {
  if (!tasks || tasks.length === 0) return [];
  const results: any[] = new Array(tasks.length);
  let nextIndex = 0;
  const workerCount = Math.min(Math.max(1, limit), tasks.length);

  async function runOne(fn: () => Promise<T>) {
    let attempts = 0;
    let lastErr: any;
    while (attempts <= maxRetries) {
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
      reason: String(lastErr && lastErr.message ? lastErr.message : lastErr),
      attempts,
    };
  }

  async function worker(): Promise<void> {
    while (nextIndex < tasks.length) {
      const idx = nextIndex++;
      results[idx] = await runOne(tasks[idx]);
    }
  }

  await Promise.all(Array.from({ length: workerCount }, () => worker()));
  return results;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "retry_flaky_and_isolate_permanent_failure",
                            "mode": "script",
                            "expected": [
                                {"status": "fulfilled", "value": "ok", "attempts": 2},
                                {"status": "rejected", "reason": "boom", "attempts": 3},
                            ],
                            "script_by_language": {
                                "javascript": """
let c1 = 0;
const t1 = async () => { c1++; if (c1 < 2) throw new Error("temp"); return "ok"; };
const t2 = async () => { throw new Error("boom"); };
return await runWithRetry([t1, t2], 2, 2);
""",
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "zero_retries",
                            "mode": "script",
                            "expected": [{"status": "rejected", "reason": "fail", "attempts": 1}],
                            "script_by_language": {
                                "javascript": "return await runWithRetry([async () => { throw new Error('fail'); }], 1, 0);"
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(N * maxRetries)", "space": "O(N)"},
                    "hint_ladder": [
                        "Wrap each single task execution in a `try/catch` retry loop inside your worker so failures never kill the worker.",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: In-Flight Deduplication & TTL Cache",
                    "prompt_markdown_en": """### Problem Statement
Multiple React components mounted at the same time often call `get("/api/user/42")` simultaneously.

Implement `createRequestClient(fetcher, ttlMs, nowFn = Date.now)` returning an object `{ get(key) }`:
1. **Cache Hit**: If `key` has a cached resolved value whose age `nowFn() - cachedAt < ttlMs`, return the cached value immediately without calling `fetcher`.
2. **In-Flight Deduplication**: If a `fetcher(key)` call is **currently pending** for `key`, subsequent `get(key)` calls must share that **same in-flight Promise** instead of triggering a duplicate network request.
3. **Failure Handling**: If `fetcher(key)` rejects, remove it from the in-flight map and do **NOT** cache the rejection—future calls to `get(key)` must retry `fetcher(key)`.""",
                    "glossary_en": {
                        "in-flight deduplication": "Coalescing multiple concurrent requests for the same key onto a single active network call.",
                    },
                    "reading_traps": [
                        "Strict expiry check: cached while nowFn() - cachedAt < ttlMs",
                        "Always clean up inFlight map in finally/catch so failed requests don't stay stuck forever",
                        "Never cache rejected promises",
                    ],
                    "entry_function": {
                        "javascript": "createRequestClient",
                        "typescript": "createRequestClient",
                    },
                    "starter_code": {
                        "javascript": """function createRequestClient(fetcher, ttlMs, nowFn = Date.now) {
  // Write your solution here
}
""",
                        "typescript": """function createRequestClient<T>(fetcher: (key: string) => Promise<T>, ttlMs: number, nowFn: () => number = Date.now) {
  // Write your solution here
  return { get: async (_key: string): Promise<T> => { throw new Error("Not implemented"); } };
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function createRequestClient(fetcher, ttlMs, nowFn = Date.now) {
  const cache = new Map();
  const inFlight = new Map();

  function get(key) {
    const now = nowFn();
    const cached = cache.get(key);
    if (cached && now - cached.cachedAt < ttlMs) {
      return Promise.resolve(cached.value);
    }
    if (inFlight.has(key)) {
      return inFlight.get(key);
    }
    const promise = Promise.resolve()
      .then(() => fetcher(key))
      .then((value) => {
        cache.set(key, { value, cachedAt: nowFn() });
        inFlight.delete(key);
        return value;
      })
      .catch((err) => {
        inFlight.delete(key);
        throw err;
      });
    inFlight.set(key, promise);
    return promise;
  }

  return { get };
}
""",
                        "typescript": """function createRequestClient<T>(fetcher: (key: string) => Promise<T>, ttlMs: number, nowFn: () => number = Date.now) {
  const cache = new Map<string, { value: T; cachedAt: number }>();
  const inFlight = new Map<string, Promise<T>>();

  function get(key: string): Promise<T> {
    const now = nowFn();
    const cached = cache.get(key);
    if (cached && now - cached.cachedAt < ttlMs) {
      return Promise.resolve(cached.value);
    }
    if (inFlight.has(key)) {
      return inFlight.get(key)!;
    }
    const promise = Promise.resolve()
      .then(() => fetcher(key))
      .then((value) => {
        cache.set(key, { value, cachedAt: nowFn() });
        inFlight.delete(key);
        return value;
      })
      .catch((err) => {
        inFlight.delete(key);
        throw err;
      });
    inFlight.set(key, promise);
    return promise;
  }

  return { get };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "dedup_and_ttl_expiry",
                            "mode": "script",
                            "expected": {"calls": 2, "r1": "v1", "r2": "v1", "r3": "v1", "r4": "v2"},
                            "script_by_language": {
                                "javascript": """
let now = 1000, calls = 0;
const client = createRequestClient(async (k) => {
  calls++;
  const n = calls;
  await new Promise((r) => setTimeout(r, 15));
  return "v" + n;
}, 100, () => now);
const [r1, r2] = await Promise.all([client.get("u1"), client.get("u1")]);
now = 1050;
const r3 = await client.get("u1");
now = 1200;
const r4 = await client.get("u1");
return { calls, r1, r2, r3, r4 };
""",
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "failed_call_not_cached",
                            "mode": "script",
                            "expected": {"calls": 2, "recovered": "ok"},
                            "script_by_language": {
                                "javascript": """
let calls = 0;
const client = createRequestClient(async () => {
  calls++;
  if (calls === 1) throw new Error("net");
  return "ok";
}, 1000, () => 0);
try { await client.get("k"); } catch (_) {}
const recovered = await client.get("k");
return { calls, recovered };
""",
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(1) per get", "space": "O(K)"},
                    "hint_ladder": [
                        "Use two Maps: `cache` for resolved `{value, cachedAt}` entries and `inFlight` for pending Promises.",
                        "Clean up `inFlight.delete(key)` in both `.then` and `.catch` handlers.",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # FRONTEND 2 (Junior): Typed Event Bus & Reactive UI Store
    # =========================================================================
    {
        "slug": "frontend-event-store-junior",
        "title": "Typed Event Bus & Reactive UI State Store",
        "domain": "frontend",
        "level": "junior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Typed Event Bus & Reactive UI State Store",
            "domain": "frontend",
            "level": "junior",
            "template_type": "standard_60",
            "summary_en": "Build a clean pub/sub event bus, wildcard priority dispatcher, and selector-memoized UI state store.",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Closures & Memory Leaks in Single-Page Apps",
                    "prompt_en": "Why do forgotten `window.addEventListener` or event-bus subscriptions cause memory leaks in single-page applications, and how does React's `useEffect` cleanup function prevent them?",
                    "key_points": [
                        "Long-lived global targets hold strong references to listener closures, preventing GC of captured component state/DOM nodes",
                        "Returning an unsubscribe cleanup function from useEffect detaches listeners on unmount or dependency change",
                    ],
                    "follow_ups": [
                        "What happens if you register an inline arrow function in `addEventListener` and try to remove it later?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Web Accessibility (a11y) for Interactive Modals",
                    "prompt_en": "If you build a custom modal dialog component without a third-party UI library, what keyboard navigation and ARIA requirements are essential for screen-reader and keyboard-only users?",
                    "key_points": [
                        "role='dialog' and aria-modal='true' with aria-labelledby",
                        "Move focus into modal on open, trap Tab focus inside, Escape closes modal",
                        "Restore focus to the triggering button when the modal closes",
                    ],
                    "follow_ups": [
                        "Why should you prefer native `<button>` elements over `<div onClick>`?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Safe Pub/Sub Event Bus",
                    "prompt_markdown_en": """### Problem Statement
Implement `createEventBus()` returning `{ on, once, emit }`:
- `on(event, listener)`: subscribes `listener(payload)` to `event` and returns an **unsubscribe function** `() => void`.
- `once(event, listener)`: subscribes `listener` so it fires **at most once** and automatically unsubscribes itself. Also returns an unsubscribe function so the caller can cancel it before it ever fires.
- `emit(event, payload)`: invokes all currently registered listeners for `event` in **registration order**.
- **Re-entrancy Safety**: If a listener unsubscribes itself or another listener *during* an `emit`, the remaining listeners from the snapshot taken at the start of `emit` must not be skipped unexpectedly (specifically, snapshot the listener list before iterating).""",
                    "glossary_en": {
                        "re-entrancy": "Modifying a collection (such as unsubscribing) while it is actively being iterated over.",
                    },
                    "reading_traps": [
                        "Snapshot listeners before iterating during emit so unsubscribing inside a callback doesn't skip the next listener",
                        "once() must ALSO return a working cancel/unsubscribe function",
                    ],
                    "entry_function": {
                        "javascript": "createEventBus",
                        "typescript": "createEventBus",
                    },
                    "starter_code": {
                        "javascript": """function createEventBus() {
  // Write your solution here
}
""",
                        "typescript": """function createEventBus() {
  // Write your solution here
}
""",
                    },
                    "reference_solution": {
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
      off();
      fn(payload);
    };
    off = on(event, wrapper);
    return off;
  }

  function emit(event, payload) {
    const arr = listeners.get(event);
    if (!arr) return;
    const snapshot = arr.slice();
    for (const entry of snapshot) {
      entry.fn(payload);
    }
  }

  return { on, once, emit };
}
""",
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
      off();
      fn(payload);
    };
    off = on(event, wrapper);
    return off;
  }

  function emit(event: string, payload?: any) {
    const arr = listeners.get(event);
    if (!arr) return;
    const snapshot = arr.slice();
    for (const entry of snapshot) {
      entry.fn(payload);
    }
  }

  return { on, once, emit };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "on_once_and_safe_self_unsubscribe",
                            "mode": "script",
                            "expected": ["first:1", "once:1", "second:1", "second:2"],
                            "script_by_language": {
                                "javascript": """
const bus = createEventBus();
const out = [];
const off1 = bus.on("save", (v) => { out.push("first:" + v); off1(); });
bus.once("save", (v) => out.push("once:" + v));
bus.on("save", (v) => out.push("second:" + v));
bus.emit("save", 1);
bus.emit("save", 2);
return out;
""",
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "cancel_once_before_emit",
                            "mode": "script",
                            "expected": [],
                            "script_by_language": {
                                "javascript": """
const bus = createEventBus();
const out = [];
const cancel = bus.once("x", (v) => out.push(v));
cancel();
bus.emit("x", 42);
return out;
""",
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(L) per emit", "space": "O(L)"},
                    "hint_ladder": [
                        "Copy the listener array (`arr.slice()`) before iterating inside `emit`.",
                        "Implement `once` on top of `on` using a wrapper that calls `off()` before invoking `fn`.",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Wildcard Topics & Priority Dispatch",
                    "prompt_markdown_en": """### Problem Statement
Analytics and logging modules need to listen to groups of events with explicit priority.

Implement `createPriorityBus()` returning `{ on(pattern, fn, priority = 0), emit(topic, payload) }`:
- `pattern` can be:
  - Exact topic name (e.g., `"cart.add"`), OR
  - Global wildcard `"*"` matching every topic, OR
  - Prefix wildcard ending with `".*"` (e.g., `"cart.*"` matches `"cart.add"` and `"cart.item.remove"`, but does **NOT** match `"cart"` alone or `"cart2.add"`).
- When `emit(topic, payload)` runs, invoke all matching listeners sorted by **higher `priority` first**; ties break by **registration order (FIFO)**.
- `on(...)` returns an unsubscribe function.""",
                    "glossary_en": {
                        "prefix wildcard": "A pattern like 'cart.*' matching any dotted sub-topic under the 'cart.' namespace.",
                    },
                    "reading_traps": [
                        "'cart.*' must NOT match 'cart' or 'cart2.add'—must check topic.startsWith('cart.')",
                        "Higher numeric priority runs FIRST; ties preserve registration order",
                    ],
                    "entry_function": {
                        "javascript": "createPriorityBus",
                        "typescript": "createPriorityBus",
                    },
                    "starter_code": {
                        "javascript": """function createPriorityBus() {
  // Write your solution here
}
""",
                        "typescript": """function createPriorityBus() {
  // Write your solution here
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function createPriorityBus() {
  const subs = [];
  let seq = 0;

  function matches(pattern, topic) {
    if (pattern === "*") return true;
    if (pattern.endsWith(".*")) {
      const prefix = pattern.slice(0, -1); // keeps trailing dot
      return topic.startsWith(prefix) && topic.length > prefix.length;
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
      .sort((a, b) => b.priority - a.priority || a.order - b.order);
    for (const s of matched) {
      s.fn(payload, topic);
    }
  }

  return { on, emit };
}
""",
                        "typescript": """function createPriorityBus() {
  const subs: Array<{ pattern: string; fn: (payload?: any, topic?: string) => void; priority: number; order: number }> = [];
  let seq = 0;

  function matches(pattern: string, topic: string): boolean {
    if (pattern === "*") return true;
    if (pattern.endsWith(".*")) {
      const prefix = pattern.slice(0, -1);
      return topic.startsWith(prefix) && topic.length > prefix.length;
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
      .sort((a, b) => b.priority - a.priority || a.order - b.order);
    for (const s of matched) {
      s.fn(payload, topic);
    }
  }

  return { on, emit };
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "wildcard_and_priority_order",
                            "mode": "script",
                            "expected": ["high-wild", "exact", "global"],
                            "script_by_language": {
                                "javascript": """
const bus = createPriorityBus();
const out = [];
bus.on("cart.add", () => out.push("exact"), 5);
bus.on("cart.*", () => out.push("high-wild"), 10);
bus.on("*", () => out.push("global"), 5);
bus.on("cart2.*", () => out.push("wrong"), 100);
bus.emit("cart.add", {});
return out;
""",
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "cart_wildcard_does_not_match_bare_cart",
                            "mode": "script",
                            "expected": [],
                            "script_by_language": {
                                "javascript": """
const bus = createPriorityBus();
const out = [];
bus.on("cart.*", () => out.push("hit"));
bus.emit("cart", {});
return out;
""",
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(S log S) per emit", "space": "O(S)"},
                    "hint_ladder": [
                        "Store a monotonically increasing registration sequence number on each subscription so tie-breaking is deterministic.",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Selector-Memoized Reactive Store",
                    "prompt_markdown_en": """### Problem Statement
Implement a lightweight Redux/Zustand-style store `createStore(initialState)` returning `{ getState, setState, subscribeSelector }`:
- `getState()` returns the current state object.
- `setState(updater)` accepts either a partial object to shallow-merge (`{ ...state, ...updater }`) or a function `(prevState) => nextState`.
- `subscribeSelector(selector, listener)` subscribes to a derived value `selector(state)` and invokes `listener(nextSlice, prevSlice)` **ONLY when the selected value changes** under shallow equality (primitives compared via `Object.is`, plain objects/arrays compared one level deep).
- Returns an unsubscribe function.""",
                    "glossary_en": {
                        "shallow equality": "Comparing primitives with Object.is and checking that objects/arrays have the exact same keys/length with Object.is-equal direct values.",
                    },
                    "reading_traps": [
                        "Do not notify listener if unrelated state keys changed and the selected slice is shallow-equal",
                        "Handle both partial-object and functional updaters in setState",
                    ],
                    "entry_function": {
                        "javascript": "createStore",
                        "typescript": "createStore",
                    },
                    "starter_code": {
                        "javascript": """function createStore(initialState) {
  // Write your solution here
}
""",
                        "typescript": """function createStore<S extends Record<string, any>>(initialState: S) {
  // Write your solution here
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function createStore(initialState) {
  let state = initialState;
  const subs = [];

  function shallowEqual(a, b) {
    if (Object.is(a, b)) return true;
    if (!a || !b || typeof a !== "object" || typeof b !== "object") return false;
    if (Array.isArray(a) !== Array.isArray(b)) return false;
    const keysA = Object.keys(a);
    const keysB = Object.keys(b);
    if (keysA.length !== keysB.length) return false;
    for (const k of keysA) {
      if (!Object.prototype.hasOwnProperty.call(b, k) || !Object.is(a[k], b[k])) {
        return false;
      }
    }
    return true;
  }

  function getState() {
    return state;
  }

  function setState(updater) {
    const next = typeof updater === "function" ? updater(state) : { ...state, ...updater };
    state = next;
    for (const sub of subs.slice()) {
      const nextSlice = sub.selector(state);
      if (!shallowEqual(sub.prevSlice, nextSlice)) {
        const prev = sub.prevSlice;
        sub.prevSlice = nextSlice;
        sub.listener(nextSlice, prev);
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
}
""",
                        "typescript": """function createStore<S extends Record<string, any>>(initialState: S) {
  let state: S = initialState;
  const subs: Array<{ selector: (s: S) => any; listener: (n: any, p: any) => void; prevSlice: any }> = [];

  function shallowEqual(a: any, b: any): boolean {
    if (Object.is(a, b)) return true;
    if (!a || !b || typeof a !== "object" || typeof b !== "object") return false;
    if (Array.isArray(a) !== Array.isArray(b)) return false;
    const keysA = Object.keys(a);
    const keysB = Object.keys(b);
    if (keysA.length !== keysB.length) return false;
    for (const k of keysA) {
      if (!Object.prototype.hasOwnProperty.call(b, k) || !Object.is(a[k], b[k])) {
        return false;
      }
    }
    return true;
  }

  function getState(): S {
    return state;
  }

  function setState(updater: Partial<S> | ((prev: S) => S)) {
    state = typeof updater === "function" ? updater(state) : { ...state, ...updater };
    for (const sub of subs.slice()) {
      const nextSlice = sub.selector(state);
      if (!shallowEqual(sub.prevSlice, nextSlice)) {
        const prev = sub.prevSlice;
        sub.prevSlice = nextSlice;
        sub.listener(nextSlice, prev);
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
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "ignores_unrelated_updates_and_shallow_equal_slices",
                            "mode": "script",
                            "expected": [{"count": 2, "prev": 1}],
                            "script_by_language": {
                                "javascript": """
const store = createStore({ count: 1, theme: "dark" });
const events = [];
store.subscribeSelector(
  (s) => ({ count: s.count }),
  (next, prev) => events.push({ count: next.count, prev: prev.count })
);
store.setState({ theme: "light" });
store.setState((s) => ({ ...s, count: s.count + 1 }));
return events;
""",
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "unsubscribe_stops_notifications",
                            "mode": "script",
                            "expected": [1],
                            "script_by_language": {
                                "javascript": """
const store = createStore({ n: 0 });
const seen = [];
const off = store.subscribeSelector((s) => s.n, (n) => seen.push(n));
store.setState({ n: 1 });
off();
store.setState({ n: 2 });
return seen;
""",
                            },
                        },
                    ],
                    "expected_complexity": {"time": "O(S) per setState", "space": "O(S)"},
                    "hint_ladder": [
                        "Cache each subscriber's previous selected slice on subscribe, and compare with `shallowEqual` on each `setState`.",
                    ],
                },
            ],
        },
    },

    # =========================================================================
    # FRONTEND 3 (Senior): Component Tree Query, Diff & Style Cascade Engine
    # =========================================================================
    {
        "slug": "frontend-vdom-tree-senior",
        "title": "Component Tree Query, Patch & Style Cascade Engine",
        "domain": "frontend",
        "level": "senior",
        "template_type": "standard_60",
        "blueprint": {
            "title": "Component Tree Query, Patch & Style Cascade Engine",
            "domain": "frontend",
            "level": "senior",
            "template_type": "standard_60",
            "summary_en": "Implement a selector query engine, tree patch differ, and CSS-like style/visibility cascade resolver over a virtual UI tree.",
            "supported_languages": ["javascript", "typescript"],
            "discussion_questions": [
                {
                    "id": "dq_1",
                    "topic": "Browser Rendering Pipeline & Layout Thrashing",
                    "prompt_en": "Explain the browser rendering stages from DOM/CSSOM to pixels on screen. What is forced synchronous layout (layout thrashing), and how would you refactor a loop that reads `offsetHeight` and mutates `style.height` on 200 elements?",
                    "key_points": [
                        "Style -> Layout (Reflow) -> Paint -> Composite",
                        "Interleaving layout reads with style writes forces the browser to flush layout synchronously on every iteration",
                        "Batch all DOM reads before writes, or animate transform/opacity on the compositor thread",
                    ],
                    "follow_ups": [
                        "Why are CSS `transform` and `opacity` cheaper to animate than `top` or `width`?",
                    ],
                },
                {
                    "id": "dq_2",
                    "topic": "Frontend Security: XSS, CSRF & CSP",
                    "prompt_en": "Your web app stores JWT tokens and renders user-submitted Markdown comments. Compare storing auth tokens in `localStorage` vs `HttpOnly` cookies, and explain what additional defenses (CSP, SameSite, sanitization) you would pair with them.",
                    "key_points": [
                        "localStorage is readable by any injected XSS script; HttpOnly cookies mitigate token theft via JS",
                        "HttpOnly cookies require CSRF mitigation (SameSite=Lax/Strict, CSRF tokens, Origin checks)",
                        "Sanitize rendered Markdown/HTML and enforce strict Content-Security-Policy headers",
                    ],
                    "follow_ups": [
                        "Does `HttpOnly` completely neutralize an XSS vulnerability?",
                    ],
                },
            ],
            "coding_parts": [
                {
                    "part_number": 1,
                    "title": "Part 1: Compound Selector Query on UI Tree",
                    "prompt_markdown_en": """### Background
We are building a lightweight UI inspector over a JSON Virtual DOM tree. Each node has the shape:
`{ id: string, tag: string, classes?: string[], attrs?: Record<string, string>, children?: Node[] }`.

### Problem Statement
Implement `queryTree(root, selector)` returning an array of matching node `id` strings in **pre-order DFS** order.
A single compound `selector` may combine any subset of:
- Tag name (e.g., `button`)
- One or more class names prefixed with `.` (e.g., `.btn.primary`)
- One ID prefixed with `#` (e.g., `#submit`)
- Example compound selector: `button#submit.btn.primary` matches a node ONLY if its `tag === "button"`, `id === "submit"`, AND its `classes` array contains both `"btn"` and `"primary"`.
- If `root` is null/undefined, return `[]`.""",
                    "glossary_en": {
                        "compound selector": "A selector without spaces requiring a single element to satisfy all listed tag, id, and class conditions simultaneously.",
                        "pre-order DFS": "Visiting the parent node before recursively visiting its children from left to right.",
                    },
                    "reading_traps": [
                        "Handle optional/missing `classes` or `children` arrays safely",
                        "Compound selectors like `div.card.active` require ALL listed classes to be present",
                        "Order of output IDs must be pre-order DFS",
                    ],
                    "entry_function": {
                        "javascript": "queryTree",
                        "typescript": "queryTree",
                    },
                    "starter_code": {
                        "javascript": """function queryTree(root, selector) {
  // Write your solution here
}
""",
                        "typescript": """function queryTree(root: any, selector: string): string[] {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function queryTree(root, selector) {
  if (!root || !selector) return [];
  const tagMatch = selector.match(/^[a-zA-Z0-9_-]+/);
  const tag = tagMatch ? tagMatch[0] : null;
  const idMatch = selector.match(/#([a-zA-Z0-9_-]+)/);
  const targetId = idMatch ? idMatch[1] : null;
  const classes = [...selector.matchAll(/\\.([a-zA-Z0-9_-]+)/g)].map((m) => m[1]);

  const result = [];
  function dfs(node) {
    if (!node) return;
    const nodeClasses = new Set(node.classes || []);
    const okTag = !tag || node.tag === tag;
    const okId = !targetId || node.id === targetId;
    const okClasses = classes.every((c) => nodeClasses.has(c));
    if (okTag && okId && okClasses) result.push(node.id);
    for (const child of node.children || []) dfs(child);
  }
  dfs(root);
  return result;
}
""",
                        "typescript": """function queryTree(root: any, selector: string): string[] {
  if (!root || !selector) return [];
  const tagMatch = selector.match(/^[a-zA-Z0-9_-]+/);
  const tag = tagMatch ? tagMatch[0] : null;
  const idMatch = selector.match(/#([a-zA-Z0-9_-]+)/);
  const targetId = idMatch ? idMatch[1] : null;
  const classes = [...selector.matchAll(/\\.([a-zA-Z0-9_-]+)/g)].map((m) => m[1]);

  const result: string[] = [];
  function dfs(node: any) {
    if (!node) return;
    const nodeClasses = new Set<string>(node.classes || []);
    const okTag = !tag || node.tag === tag;
    const okId = !targetId || node.id === targetId;
    const okClasses = classes.every((c) => nodeClasses.has(c));
    if (okTag && okId && okClasses) result.push(node.id);
    for (const child of node.children || []) dfs(child);
  }
  dfs(root);
  return result;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "compound_tag_and_classes",
                            "args": [
                                {
                                    "id": "root", "tag": "div", "classes": ["app"],
                                    "children": [
                                        {"id": "b1", "tag": "button", "classes": ["btn", "primary"]},
                                        {"id": "b2", "tag": "button", "classes": ["btn"]},
                                        {"id": "a1", "tag": "a", "classes": ["btn", "primary"]},
                                    ],
                                },
                                "button.btn.primary",
                            ],
                            "expected": ["b1"],
                        },
                    ],
                    "hidden_tests": [
                        {"name": "null_root", "args": [None, ".btn"], "expected": []},
                        {
                            "name": "id_selector",
                            "args": [
                                {"id": "r", "tag": "section", "children": [{"id": "hero", "tag": "div"}]},
                                "#hero",
                            ],
                            "expected": ["hero"],
                        },
                    ],
                    "expected_complexity": {"time": "O(N * C)", "space": "O(H + N)"},
                    "hint_ladder": [
                        "Parse the compound selector once before traversing into `{ tag, id, classes }`.",
                    ],
                },
                {
                    "part_number": 2,
                    "title": "Part 2: Minimal UI Tree Patch Diff",
                    "prompt_markdown_en": """### Problem Statement
Given two virtual UI trees `prevNode` and `nextNode` where each node is `{ tag, props?: Record<string, any>, text?: string, children?: Node[] }`, write `diffTrees(prevNode, nextNode)` returning a list of minimal patch operations identified by child-index `path` (starting at `[]` for root):
- If `prevNode.tag !== nextNode.tag`: emit `{ op: "REPLACE", path, node: nextNode }` and **do NOT recurse** into children.
- Otherwise:
  - If `props` changed (keys added, updated, or removed with `null` indicating removal), emit `{ op: "PROPS", path, changes }` where `changes` maps each modified key to its new value (or `null` if deleted).
  - If `(prevNode.text ?? "") !== (nextNode.text ?? "")`, emit `{ op: "TEXT", path, value: nextNode.text ?? "" }`.
  - Compare `children` by index `0 .. max(lenPrev, lenNext) - 1`: missing prev -> `{ op: "INSERT", path: [...path, i], node }`; missing next -> `{ op: "REMOVE", path: [...path, i] }`; both exist -> recurse.""",
                    "glossary_en": {
                        "reconciliation": "Comparing a previous virtual tree against a new tree to emit minimal DOM mutations.",
                    },
                    "reading_traps": [
                        "When tag differs, emit REPLACE and STOP recursing into children",
                        "Removed props must appear in changes with value null",
                    ],
                    "entry_function": {
                        "javascript": "diffTrees",
                        "typescript": "diffTrees",
                    },
                    "starter_code": {
                        "javascript": """function diffTrees(prevNode, nextNode) {
  // Write your solution here
}
""",
                        "typescript": """function diffTrees(prevNode: any, nextNode: any): any[] {
  // Write your solution here
  return [];
}
""",
                    },
                    "reference_solution": {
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
      return;
    }
    const prevProps = prev.props || {};
    const nextProps = next.props || {};
    const changes = {};
    const keys = new Set([...Object.keys(prevProps), ...Object.keys(nextProps)]);
    for (const k of [...keys].sort()) {
      const hasNext = Object.prototype.hasOwnProperty.call(nextProps, k);
      if (!hasNext) {
        changes[k] = null;
      } else if (prevProps[k] !== nextProps[k]) {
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
}
""",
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
      return;
    }
    const prevProps = prev.props || {};
    const nextProps = next.props || {};
    const changes: Record<string, any> = {};
    const keys = new Set([...Object.keys(prevProps), ...Object.keys(nextProps)]);
    for (const k of [...keys].sort()) {
      const hasNext = Object.prototype.hasOwnProperty.call(nextProps, k);
      if (!hasNext) {
        changes[k] = null;
      } else if (prevProps[k] !== nextProps[k]) {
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
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "props_text_and_child_replace",
                            "args": [
                                {"tag": "div", "props": {"class": "a", "old": 1}, "children": [{"tag": "span", "text": "hi"}]},
                                {"tag": "div", "props": {"class": "b"}, "children": [{"tag": "p", "text": "bye"}]},
                            ],
                            "expected": [
                                {"op": "PROPS", "path": [], "changes": {"class": "b", "old": None}},
                                {"op": "REPLACE", "path": [0], "node": {"tag": "p", "text": "bye"}},
                            ],
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "identical_trees_zero_patches",
                            "args": [
                                {"tag": "div", "text": "same"},
                                {"tag": "div", "text": "same"},
                            ],
                            "expected": [],
                        },
                    ],
                    "expected_complexity": {"time": "O(N + P)", "space": "O(H + N)"},
                    "hint_ladder": [
                        "Recurse with `(prev, next, path)` and bail out early whenever `prev.tag !== next.tag`.",
                    ],
                },
                {
                    "part_number": 3,
                    "title": "Part 3: Inherited Style & Visibility Cascade",
                    "prompt_markdown_en": """### Problem Statement
Implement `resolveComputedStyles(root)` returning a map `Record<nodeId, ComputedStyle>` for every **visible** node in the tree:
- Inheritable CSS properties: `"color"` (default `"black"`) and `"fontSize"` (default `"16px"`). Children inherit these from their parent unless overridden in `node.style`.
- Non-inheritable properties (e.g., `"margin"`, `"background"`): included on a node ONLY if explicitly declared in `node.style` (never inherited from parent).
- **Visibility Cascade**: If a node sets `style.display === "none"`, **omit that node AND its entire subtree** from the output map!""",
                    "glossary_en": {
                        "cascade / inheritance": "Propagating specific CSS properties down the element tree from parent to descendants.",
                    },
                    "reading_traps": [
                        "display: 'none' hides the node AND all its descendants (even if a child specifies display: 'block')",
                        "Only color and fontSize inherit; non-inheritable keys like background must not leak to children",
                    ],
                    "entry_function": {
                        "javascript": "resolveComputedStyles",
                        "typescript": "resolveComputedStyles",
                    },
                    "starter_code": {
                        "javascript": """function resolveComputedStyles(root) {
  // Write your solution here
}
""",
                        "typescript": """function resolveComputedStyles(root: any): Record<string, Record<string, string>> {
  // Write your solution here
  return {};
}
""",
                    },
                    "reference_solution": {
                        "javascript": """function resolveComputedStyles(root) {
  const result = {};
  const INHERITABLE = new Set(["color", "fontSize"]);

  function dfs(node, inherited) {
    if (!node) return;
    const own = node.style || {};
    if (own.display === "none") return;

    const computed = { ...inherited };
    const nextInherited = { ...inherited };
    for (const [k, v] of Object.entries(own)) {
      computed[k] = v;
      if (INHERITABLE.has(k)) {
        nextInherited[k] = v;
      }
    }
    result[node.id] = computed;
    for (const child of node.children || []) {
      dfs(child, nextInherited);
    }
  }

  dfs(root, { color: "black", fontSize: "16px" });
  return result;
}
""",
                        "typescript": """function resolveComputedStyles(root: any): Record<string, Record<string, string>> {
  const result: Record<string, Record<string, string>> = {};
  const INHERITABLE = new Set(["color", "fontSize"]);

  function dfs(node: any, inherited: Record<string, string>) {
    if (!node) return;
    const own: Record<string, string> = node.style || {};
    if (own.display === "none") return;

    const computed: Record<string, string> = { ...inherited };
    const nextInherited: Record<string, string> = { ...inherited };
    for (const [k, v] of Object.entries(own)) {
      computed[k] = v;
      if (INHERITABLE.has(k)) {
        nextInherited[k] = v;
      }
    }
    result[node.id] = computed;
    for (const child of node.children || []) {
      dfs(child, nextInherited);
    }
  }

  dfs(root, { color: "black", fontSize: "16px" });
  return result;
}
""",
                    },
                    "visible_tests": [
                        {
                            "name": "inheritance_and_display_none_pruning",
                            "args": [{
                                "id": "root", "style": {"color": "navy", "background": "white"},
                                "children": [
                                    {"id": "child", "style": {"fontSize": "20px"}},
                                    {"id": "hidden", "style": {"display": "none"}, "children": [{"id": "inner", "style": {"display": "block"}}]},
                                ],
                            }],
                            "expected": {
                                "root": {"color": "navy", "fontSize": "16px", "background": "white"},
                                "child": {"color": "navy", "fontSize": "20px"},
                            },
                        },
                    ],
                    "hidden_tests": [
                        {
                            "name": "default_root_styles",
                            "args": [{"id": "only"}],
                            "expected": {"only": {"color": "black", "fontSize": "16px"}},
                        },
                    ],
                    "expected_complexity": {"time": "O(N)", "space": "O(N)"},
                    "hint_ladder": [
                        "Pass only the inheritable dictionary `{ color, fontSize }` down recursive calls, and return early on `display === 'none'`.",
                    ],
                },
            ],
        },
    },
]


def _merge_zh_overlay(slug: str, blueprint: dict) -> dict:
    """Merge Chinese localization overlays and Debug & Modify overlays into a seed blueprint copy."""
    import copy

    merged = copy.deepcopy(blueprint)
    zh = SEED_TRANSLATIONS_ZH.get(slug)
    if zh:
        merged["title_zh"] = zh.get("title_zh", "")
        merged["summary_zh"] = zh.get("summary_zh", "")

        dq_zh = zh.get("discussions") or {}
        for dq in merged.get("discussion_questions") or []:
            tr = dq_zh.get(dq.get("id"))
            if tr:
                dq["topic_zh"] = tr.get("topic_zh", "")
                dq["prompt_zh"] = tr.get("prompt_zh", "")

        parts_zh = zh.get("parts") or {}
        for part in merged.get("coding_parts") or []:
            tr = parts_zh.get(part.get("part_number"))
            if tr:
                part["title_zh"] = tr.get("title_zh", "")
                part["prompt_markdown_zh"] = tr.get("prompt_markdown_zh", "")
                part["glossary_zh"] = tr.get("glossary_zh", {})
                part["hint_ladder_zh"] = tr.get("hint_ladder_zh", [])

    extra_dqs = SEED_EXTRA_DISCUSSIONS.get(slug) or []
    if extra_dqs:
        existing_dqs = list(merged.get("discussion_questions") or [])
        existing_ids = {dq.get("id") for dq in existing_dqs if isinstance(dq, dict)}
        for extra_dq in extra_dqs:
            if extra_dq.get("id") not in existing_ids:
                existing_dqs.append(copy.deepcopy(extra_dq))
        merged["discussion_questions"] = existing_dqs

    debug_parts = SEED_DEBUG_VARIANTS.get(slug) or {}
    if debug_parts:
        for part in merged.get("coding_parts") or []:
            dvar = debug_parts.get(part.get("part_number"))
            if dvar:
                part["debug_starter_code"] = dict(dvar.get("debug_starter_code") or {})
                part["debug_task_note_en"] = str(dvar.get("debug_task_note_en") or "")
                part["debug_task_note_zh"] = str(dvar.get("debug_task_note_zh") or "")
                part["debug_bugs_rubric"] = list(dvar.get("debug_bugs_rubric") or [])

    add_compiled_variants(slug, merged)
    return merged


def get_all_seed_question_sets() -> list[dict]:
    """Return all built-in Karat seed sets across all 6 Engineering Tracks (48 total)."""
    return (
        list(SEED_QUESTION_SETS)
        + list(BACKEND_JUNIOR_SEED_SETS)
        + list(BACKEND_EXTRA_SEED_SETS)
        + list(FRONTEND_JUNIOR_SEED_SETS)
        + list(FRONTEND_EXTRA_SEED_SETS)
        + list(EXTENDED_SEED_QUESTION_SETS)
        + list(DEVOPS_JUNIOR_SEED_SETS)
        + list(DEVOPS_EXTRA_SEED_SETS)
    )


async def ensure_seed_question_sets(db: AsyncSession) -> int:
    """Idempotently upsert all built-in Karat seed question sets (including Chinese overlays)."""
    inserted = 0
    updated = 0
    for item in get_all_seed_question_sets():
        merged_bp = _merge_zh_overlay(item["slug"], item["blueprint"])
        stmt = select(KaratQuestionSet).where(KaratQuestionSet.slug == item["slug"])
        existing = (await db.execute(stmt)).scalars().first()
        if existing:
            # Keep built-in seeded blueprints in sync when test cases or localizations are updated
            if existing.is_seeded and existing.blueprint_json != merged_bp:
                existing.title = item["title"]
                existing.domain = item["domain"]
                existing.level = item["level"]
                existing.template_type = item["template_type"]
                existing.blueprint_json = merged_bp
                updated += 1
            continue
        row = KaratQuestionSet(
            slug=item["slug"],
            title=item["title"],
            domain=item["domain"],
            level=item["level"],
            template_type=item["template_type"],
            blueprint_json=merged_bp,
            verification_status="verified",
            is_seeded=True,
        )
        db.add(row)
        inserted += 1
    if inserted or updated:
        await db.commit()
    return inserted
