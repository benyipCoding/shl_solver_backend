"""Native coding variants for existing Karat sets, sharing their prompts and test cases."""
from __future__ import annotations

from dataclasses import dataclass
from textwrap import indent

from app.services.karat.compiled_harness import java_value


@dataclass(frozen=True)
class Implementation:
    signature: str
    body: str
    # Localized defects correspond to the set's existing debug_bugs_rubric.
    defects: dict[str, str]
    go_example: str = ""

    def debug_body(self) -> str:
        code = self.body
        for correct, buggy in self.defects.items():
            if code.count(correct) != 1:
                raise ValueError(f"Invalid debug variant for {self.signature}: {correct}")
            code = code.replace(correct, buggy)
        return code


_JAVA_GRAPH = """Map<String, Set<String>> children = new HashMap<>();
Map<String, Integer> degree = new HashMap<>();
for (String service : services) {
    children.put(service, new TreeSet<>());
    degree.put(service, 0);
}
for (List<String> edge : dependencies) {
    if (children.get(edge.get(1)).add(edge.get(0))) {
        degree.merge(edge.get(0), 1, Integer::sum);
    }
}
"""

_JAVA = {
    "backend-badge-audit-mid": {
        1: Implementation(
            "List<List<String>> findMismatchedEntries(List<List<String>> records)",
            """Set<String> inside = new HashSet<>();
Set<String> missingExit = new TreeSet<>();
Set<String> missingEnter = new TreeSet<>();
for (List<String> record : records) {
    String name = record.get(0);
    if (record.get(1).equals("enter")) {
        if (!inside.add(name)) {
            missingExit.add(name);
        }
    } else if (!inside.remove(name)) {
        missingEnter.add(name);
    }
}
missingExit.addAll(inside);
return List.of(new ArrayList<>(missingExit), new ArrayList<>(missingEnter));""",
            {
                "missingExit.addAll(inside);\n": "",
                "missingExit.add(name);": "missingExit.add(name);\n            inside.remove(name);",
                "missingExit = new TreeSet<>": "missingExit = new LinkedHashSet<>",
                "missingEnter = new TreeSet<>": "missingEnter = new LinkedHashSet<>",
            },
        ),
        2: Implementation(
            "Map<String, List<String>> findBurstAccess(List<List<String>> badgeTimes)",
            """Map<String, List<String>> byName = new HashMap<>();
for (List<String> row : badgeTimes) {
    byName.computeIfAbsent(row.get(0), k -> new ArrayList<>()).add(row.get(1));
}
Map<String, List<String>> result = new HashMap<>();
for (var entry : byName.entrySet()) {
    List<String> times = entry.getValue();
    times.sort(Comparator.comparingInt(Integer::parseInt));
    int[] minutes = times.stream().mapToInt(Integer::parseInt)
        .map(t -> t / 100 * 60 + t % 100).toArray();
    for (int i = 0; i + 2 < times.size(); i++) {
        if (minutes[i + 2] - minutes[i] > 60) continue;
        int end = i + 3;
        while (end < times.size() && minutes[end] - minutes[i] <= 60) end++;
        result.put(entry.getKey(), times.subList(i, end));
        break;
    }
}
return result;""",
            {
                ".map(t -> t / 100 * 60 + t % 100)": "",
                "        while (end < times.size() && minutes[end] - minutes[i] <= 60) end++;\n": "",
            },
        ),
        3: Implementation(
            "Map<String, Object> findPeakOccupancy(List<List<Object>> intervals)",
            """record Event(int time, String name, int delta) {}
List<Event> events = new ArrayList<>();
for (List<Object> row : intervals) {
    events.add(new Event((int) row.get(1), (String) row.get(0), 1));
    events.add(new Event((int) row.get(2), (String) row.get(0), -1));
}
events.sort(Comparator.comparingInt(Event::time).thenComparingInt(Event::delta));
Set<String> active = new TreeSet<>();
List<String> members = new ArrayList<>();
List<Integer> window = new ArrayList<>();
for (int i = 0; i + 1 < events.size(); i++) {
    Event e = events.get(i);
    if (e.delta() < 0) active.remove(e.name());
    else active.add(e.name());
    int next = events.get(i + 1).time();
    if (next > e.time() && active.size() > members.size()) {
        members = new ArrayList<>(active);
        window = List.of(e.time(), next);
    }
}
return Map.of("members", members, "window", window);""",
            {
                "thenComparingInt(Event::delta)": "thenComparingInt(e -> -e.delta())",
                "next > e.time() && active.size() >": "active.size() >=",
            },
        ),
    },
    "backend-build-graph-junior": {
        1: Implementation(
            "List<List<String>> findBaseAndTop(List<String> services, List<List<String>> dependencies)",
            """Set<String> base = new TreeSet<>(services);
Set<String> top = new TreeSet<>(services);
for (List<String> edge : dependencies) {
    base.remove(edge.get(0));
    top.remove(edge.get(1));
}
return List.of(new ArrayList<>(base), new ArrayList<>(top));""",
            {
                "Set<String> base = new TreeSet<>(services);": """Set<String> nodes = new LinkedHashSet<>();
for (List<String> edge : dependencies) nodes.addAll(edge);
Set<String> base = new LinkedHashSet<>(nodes);""",
                "top = new TreeSet<>(services)": "top = new LinkedHashSet<>(nodes)",
            },
        ),
        2: Implementation(
            "List<String> resolveBuildOrder(List<String> services, List<List<String>> dependencies)",
            _JAVA_GRAPH + """Queue<String> ready = new PriorityQueue<>();
for (String service : services) {
    if (degree.get(service) == 0) ready.add(service);
}
List<String> order = new ArrayList<>();
while (!ready.isEmpty()) {
    String service = ready.remove();
    order.add(service);
    for (String next : children.get(service)) {
        if (degree.merge(next, -1, Integer::sum) == 0) ready.add(next);
    }
}
return order.size() == services.size() ? order : List.of();""",
            {
                "new PriorityQueue<>()": "new ArrayDeque<>()",
                "order.size() == services.size() ? order : List.of()": "order",
                "Set<String>> children": "List<String>> children",
                "new TreeSet<>()": "new ArrayList<>()",
            },
        ),
        3: Implementation(
            "List<List<String>> computeParallelStages(List<String> services, List<List<String>> dependencies)",
            _JAVA_GRAPH + """List<String> ready = new ArrayList<>();
for (String service : services) {
    if (degree.get(service) == 0) ready.add(service);
}
List<List<String>> stages = new ArrayList<>();
int built = 0;
while (!ready.isEmpty()) {
    Collections.sort(ready);
    List<String> wave = ready;
    ready = new ArrayList<>();
    for (int i = 0; i < wave.size(); i++) {
        built++;
        for (String next : children.get(wave.get(i))) {
            if (degree.merge(next, -1, Integer::sum) == 0) ready.add(next);
        }
    }
    stages.add(wave);
}
return built == services.size() ? stages : List.of();""",
            {
                "    Collections.sort(ready);\n": "",
                "== 0) ready.add(next)": "== 0) wave.add(next)",
                "Set<String>> children": "List<String>> children",
                "new TreeSet<>()": "new ArrayList<>()",
            },
        ),
    },
    "backend-rate-limiter-senior": {
        1: Implementation(
            "List<String> filterFixedWindow(List<List<Object>> requests, int limit, int windowSec)",
            """Map<String, Integer> counts = new HashMap<>();
List<String> accepted = new ArrayList<>();
for (List<Object> row : requests) {
    int bucket = Math.floorDiv((int) row.get(2), windowSec);
    String key = row.get(1) + ":" + bucket;
    int count = counts.getOrDefault(key, 0);
    if (count < limit) {
        counts.put(key, count + 1);
        accepted.add((String) row.get(0));
    }
}
return accepted;""",
            {'row.get(1) + ":" + bucket': "String.valueOf(bucket)", "count < limit": "count <= limit"},
        ),
        2: Implementation(
            "List<String> filterSlidingWindow(List<List<Object>> requests, int limit, int windowSec)",
            """Map<String, Deque<Integer>> logs = new HashMap<>();
List<String> accepted = new ArrayList<>();
for (List<Object> row : requests) {
    int time = (int) row.get(2);
    Deque<Integer> log = logs.computeIfAbsent((String) row.get(1), k -> new ArrayDeque<>());
    while (!log.isEmpty() && log.peek() <= time - windowSec) log.remove();
    if (log.size() < limit) {
        accepted.add((String) row.get(0));
        log.add(time);
    }
}
return accepted;""",
            {
                "log.peek() <=": "log.peek() <",
                "        log.add(time);\n    }": "    }\n    log.add(time);",
            },
        ),
        3: Implementation(
            "List<String> filterHierarchicalQuota(List<List<Object>> requests, int userLimit, int tenantLimit, int windowSec)",
            """Map<List<Object>, Deque<Integer>> users = new HashMap<>();
Map<String, Deque<Integer>> tenants = new HashMap<>();
List<String> accepted = new ArrayList<>();
for (List<Object> row : requests) {
    int time = (int) row.get(3);
    String tenant = (String) row.get(1);
    var u = users.computeIfAbsent(List.of(tenant, row.get(2)), k -> new ArrayDeque<>());
    var t = tenants.computeIfAbsent(tenant, k -> new ArrayDeque<>());
    while (!u.isEmpty() && u.peek() <= time - windowSec) u.remove();
    while (!t.isEmpty() && t.peek() <= time - windowSec) t.remove();
    if (u.size() >= userLimit) continue;
    if (t.size() >= tenantLimit) continue;
    u.add(time);
    t.add(time);
    accepted.add((String) row.get(0));
}
return accepted;""",
            {
                "List.of(tenant, row.get(2))": "List.of(row.get(2))",
                "if (t.size() >= tenantLimit) continue;\n    u.add(time);":
                    "u.add(time);\n    if (t.size() >= tenantLimit) continue;",
            },
        ),
    },
}


def _java_program(impl: Implementation, name: str, args: list, body: str) -> str:
    sample = indent(",\n".join(java_value(arg) for arg in args), "            ")
    return f"""import java.util.*;

public class Main {{
    public static {impl.signature} {{
{indent(body, "        ")}
    }}

    public static void main(String[] args) {{
        System.out.println({name}(
{sample}
        ));
    }}
}}
"""


_GO = {
    "backend-badge-audit-mid": {
        1: Implementation(
            "findMismatchedEntries(records [][]string) [][]string",
            """inside, missingExit, missingEnter := map[string]bool{}, map[string]bool{}, map[string]bool{}
for _, row := range records {
    name := row[0]
    if row[1] == "enter" {
        if inside[name] {
            missingExit[name] = true
        }
        inside[name] = true
    } else {
        if !inside[name] { missingEnter[name] = true }
        delete(inside, name)
    }
}
for name := range inside { missingExit[name] = true }
names := func(set map[string]bool) []string {
    result := []string{}
    for name := range set { result = append(result, name) }
    sort.Strings(result)
    return result
}
return [][]string{names(missingExit), names(missingEnter)}""",
            {
                "for name := range inside { missingExit[name] = true }\n": "",
                "inside[name] = true": "inside[name] = !inside[name]",
                "    sort.Strings(result)\n": "",
            },
            '[][]string{{"Paul", "enter"}, {"Paul", "enter"}, {"Paul", "exit"}, {"Alice", "enter"}}',
        ),
        2: Implementation(
            "findBurstAccess(badgeTimes [][]string) map[string][]string",
            """minutes := func(s string) int {
    t, _ := strconv.Atoi(s)
    return t/100*60 + t%100
}
groups := map[string][]string{}
for _, row := range badgeTimes { groups[row[0]] = append(groups[row[0]], row[1]) }
result := map[string][]string{}
for name, times := range groups {
    sort.Slice(times, func(i, j int) bool { return minutes(times[i]) < minutes(times[j]) })
    for i, start := range times {
        end := i
        for end < len(times) && minutes(times[end])-minutes(start) <= 60 { end++ }
        if end-i >= 3 {
            result[name] = times[i:end]
            break
        }
    }
}
return result""",
            {"t/100*60 + t%100": "t", "times[i:end]": "times[i:i+3]"},
            '[][]string{{"Paul", "1355"}, {"Paul", "1315"}, {"Paul", "1405"}, {"Paul", "1320"}}',
        ),
        3: Implementation(
            "findPeakOccupancy(intervals [][]any) map[string]any",
            """type event struct { time int; name string; delta int }
events := []event{}
for _, row := range intervals {
    name := row[0].(string)
    events = append(events, event{int(row[1].(float64)), name, 1}, event{int(row[2].(float64)), name, -1})
}
sort.Slice(events, func(i, j int) bool {
    if events[i].time == events[j].time { return events[i].delta < events[j].delta }
    return events[i].time < events[j].time
})
active := map[string]bool{}
members, window := []string{}, []int{}
for i, e := range events {
    if e.delta < 0 { delete(active, e.name) } else { active[e.name] = true }
    if i+1 == len(events) { break }
    next := events[i+1].time
    if next > e.time && len(active) > len(members) {
        members = []string{}
        for name := range active { members = append(members, name) }
        sort.Strings(members)
        window = []int{e.time, next}
    }
}
return map[string]any{"members": members, "window": window}""",
            {
                "delta < events[j].delta": "delta > events[j].delta",
                "next > e.time && len(active) >": "len(active) >=",
            },
            '[][]any{{"Alice", 10.0, 40.0}, {"Bob", 40.0, 70.0}}',
        ),
    },
    "devops-incident-alerts-mid": {
        1: Implementation(
            "findSloBreaches(logs [][]any, maxErrorRate float64) []string",
            """total, errors := map[string]int{}, map[string]int{}
for _, row := range logs {
    name := row[0].(string)
    total[name]++
    if row[1].(float64) >= 500 { errors[name]++ }
}
result := []string{}
for name, count := range total {
    if float64(errors[name])/float64(count) > maxErrorRate {
        result = append(result, name)
    }
}
sort.Strings(result)
return result""",
            {">= 500": ">= 400", "> maxErrorRate": ">= maxErrorRate"},
            '[][]any{{"api", 500.0, 20.0}, {"api", 200.0, 10.0}}, 0.5',
        ),
        2: Implementation(
            "suppressAlerts(alerts [][]any, cooldownSec int) []string",
            """sent := map[string]int{}
result := []string{}
for _, row := range alerts {
    name, ts := row[1].(string), int(row[2].(float64))
    last, found := sent[name]
    if !found || ts-last >= cooldownSec {
        result = append(result, row[0].(string))
        sent[name] = ts
    }
}
return result""",
            {">= cooldownSec": "> cooldownSec", "        sent[name] = ts\n    }": "    }\n    sent[name] = ts"},
            '[][]any{{"a1", "api", 100.0}, {"a2", "api", 160.0}}, 60',
        ),
        3: Implementation(
            "identifyRootCauses(failingServices []string, dependencies [][]string) []string",
            """failing := map[string]bool{}
for _, name := range failingServices { failing[name] = true }
deps := map[string][]string{}
for _, row := range dependencies { deps[row[0]] = append(deps[row[0]], row[1]) }
result := []string{}
for _, name := range failingServices {
    visited := map[string]bool{name: true}
    queue := append([]string{}, deps[name]...)
    root := true
    for len(queue) > 0 {
        dep := queue[0]
        queue = queue[1:]
        if visited[dep] { continue }
        visited[dep] = true
        if failing[dep] {
            root = false
            break
        }
        queue = append(queue, deps[dep]...)
    }
    if root { result = append(result, name) }
}
sort.Strings(result)
return result""",
            {"        queue = append(queue, deps[dep]...)\n": "", "sort.Strings(result)\n": ""},
            '[]string{"web", "db"}, [][]string{{"web", "api"}, {"api", "db"}}',
        ),
    },
}


def _go_program(impl: Implementation, name: str, body: str) -> str:
    imports = ["fmt"] + [pkg for pkg in ("sort", "strconv") if f"{pkg}." in body]
    headers = "\n".join(f'import "{pkg}"' for pkg in imports)
    note = "// Numbers in []any rows are float64.\n" if "[]any" in impl.signature else ""
    return f"""package main

{headers}

{note}func {impl.signature} {{
{indent(body, "    ")}
}}

func main() {{
    fmt.Println({name}({impl.go_example}))
}}
"""


def add_compiled_variants(slug: str, blueprint: dict) -> None:
    if slug in _JAVA:
        for part in blueprint["coding_parts"]:
            impl = _JAVA[slug][part["part_number"]]
            name = part["entry_function"]["javascript"]
            args = part["visible_tests"][0]["args"]
            part["entry_function"]["java"] = name
            part["starter_code"]["java"] = _java_program(impl, name, args, "// TODO\nreturn null;")
            part["debug_starter_code"]["java"] = _java_program(impl, name, args, impl.debug_body())
            part["reference_solution"]["java"] = _java_program(impl, name, args, impl.body)
        blueprint["supported_languages"].append("java")
    if slug in _GO:
        for part in blueprint["coding_parts"]:
            impl = _GO[slug][part["part_number"]]
            name = part["entry_function"]["javascript"]
            part["entry_function"]["go"] = name
            part["starter_code"]["go"] = _go_program(impl, name, "// TODO\nreturn nil")
            part["debug_starter_code"]["go"] = _go_program(impl, name, impl.debug_body())
            part["reference_solution"]["go"] = _go_program(impl, name, impl.body)
        blueprint["supported_languages"].append("go")
