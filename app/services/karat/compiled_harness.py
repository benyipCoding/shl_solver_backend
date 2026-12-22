"""Function-test drivers for the Java and Go runtimes in the Karat sandbox."""
from __future__ import annotations

import json
import re
from textwrap import indent
from typing import Any

from app.schemas.karat import CodingTestCaseBlueprint, TestCaseResultItem


def java_value(value: Any) -> str:
    """Render JSON arguments as Java values with generic types inferred at the call site."""
    if isinstance(value, list):
        if not value:
            return "new ArrayList<>()"
        items = [java_value(v) for v in value]
        if any(isinstance(v, list) for v in value):
            content = "\n" + indent(",\n".join(items), "    ") + "\n"
        else:
            content = ", ".join(items)
        return f"new ArrayList<>(Arrays.asList({content}))"
    if isinstance(value, dict):
        items = ", ".join(f"Map.entry({java_value(k)}, {java_value(v)})" for k, v in value.items())
        return f"new HashMap<>(Map.ofEntries({items}))"
    if isinstance(value, int) and not -(2**31) <= value < 2**31:
        return f"{value}L"
    return json.dumps(value)


# Use a separate driver so the candidate's Main.main can still be used for Run Code.
_JAVA_DRIVER = r'''import java.util.*;
import java.util.concurrent.Callable;

public class KaratRunner {
    static String json(Object value) {
        if (value == null || value instanceof Boolean || value instanceof Number)
            return String.valueOf(value);
        if (value instanceof Map<?, ?> map) {
            StringJoiner parts = new StringJoiner(",", "{", "}");
            map.forEach((k, v) -> parts.add(json(String.valueOf(k)) + ":" + json(v)));
            return parts.toString();
        }
        if (value instanceof Iterable<?> items) {
            StringJoiner parts = new StringJoiner(",", "[", "]");
            for (Object item : items) parts.add(json(item));
            return parts.toString();
        }
        if (value.getClass().isArray()) {
            StringJoiner parts = new StringJoiner(",", "[", "]");
            for (int i = 0; i < java.lang.reflect.Array.getLength(value); i++)
                parts.add(json(java.lang.reflect.Array.get(value, i)));
            return parts.toString();
        }
        StringBuilder text = new StringBuilder("\"");
        for (char c : value.toString().toCharArray()) {
            if (c < 32 || c == '"' || c == '\\') text.append(String.format("\\u%04x", (int)c));
            else text.append(c);
        }
        return text.append('"').toString();
    }

    static String run(Callable<Object> call) {
        long start = System.nanoTime();
        try {
            Object actual = call.call();
            long ms = (System.nanoTime() - start) / 1000000;
            return "{\"actual\":" + json(actual) + ",\"runtime_ms\":" + ms + "}";
        } catch (Throwable e) {
            return "{\"error\":" + json(e.toString()) + "}";
        }
    }

    public static void main(String[] args) {
        StringJoiner results = new StringJoiner(",", "[", "]");
'''


def java_test_files(code: str, entry: str, cases: list[CodingTestCaseBlueprint], sentinel: str) -> list[dict]:
    calls = []
    for tc in cases:
        args = ", ".join(java_value(arg) for arg in tc.args)
        calls.append(f"        results.add(run(() -> Main.{entry}({args})));")
    driver = _JAVA_DRIVER + "\n".join(calls) + f"""
        System.out.println("\\n{sentinel}" + results);
    }}
}}
"""
    return [{"name": "KaratRunner.java", "content": driver}, {"name": "Main.java", "content": code}]


_GO_IMPORTS = '''package main
import (
    kjson "encoding/json"
    kfmt "fmt"
    kreflect "reflect"
    ktime "time"
)
'''

_GO_DRIVER = '''
func karatRun(fn kreflect.Value, args []kjson.RawMessage) (result map[string]any) {
    result = make(map[string]any)
    start := ktime.Now()
    defer func() {
        if err := recover(); err != nil { result["error"] = kfmt.Sprint(err) }
        result["runtime_ms"] = ktime.Since(start).Milliseconds()
    }()
    inputs := make([]kreflect.Value, len(args))
    for i, arg := range args {
        v := kreflect.New(fn.Type().In(i))
        if err := kjson.Unmarshal(arg, v.Interface()); err != nil { panic(err) }
        inputs[i] = v.Elem()
    }
    result["actual"] = fn.Call(inputs)[0].Interface()
    return
}
'''


def go_test_files(code: str, entry: str, cases: list[CodingTestCaseBlueprint], sentinel: str) -> list[dict]:
    # The sandbox builds a single .go file. Keep imports used in the example main valid.
    code = re.sub(r"(?m)^\s*package\s+main\b", _GO_IMPORTS, code, count=1)
    code = re.sub(r"(?m)^(\s*func\s+)main\s*\(", r"\1karatExample(", code, count=1)
    args = json.dumps([tc.args for tc in cases], ensure_ascii=False)
    driver = _GO_DRIVER + f"""
func main() {{
    var cases [][]kjson.RawMessage
    if err := kjson.Unmarshal([]byte({json.dumps(args, ensure_ascii=False)}), &cases); err != nil {{ panic(err) }}
    results := []map[string]any{{}}
    for _, args := range cases {{
        results = append(results, karatRun(kreflect.ValueOf({entry}), args))
    }}
    data, err := kjson.Marshal(results)
    if err != nil {{ panic(err) }}
    kfmt.Println("\\n{sentinel}" + string(data))
}}
"""
    return [{"name": "main.go", "content": code + "\n" + driver}]


def grade_results(cases: list[CodingTestCaseBlueprint], results: list[dict]) -> list[TestCaseResultItem]:
    """Compare returned JSON against the original cases outside the candidate process."""
    items = []
    for tc, result in zip(cases, results, strict=True):
        error = result.get("error")
        actual = None if error else result["actual"]
        expected = tc.expected
        if tc.unordered and isinstance(actual, list) and isinstance(expected, list):
            actual = sorted(actual, key=lambda v: json.dumps(v, sort_keys=True))
            expected = sorted(expected, key=lambda v: json.dumps(v, sort_keys=True))
        items.append(TestCaseResultItem(
            name=tc.name,
            passed=not error and actual == expected,
            expected=json.dumps(tc.expected, ensure_ascii=False)[:300],
            actual=None if error else json.dumps(result["actual"], ensure_ascii=False)[:300],
            error=error,
            runtime_ms=result.get("runtime_ms", 0),
        ))
    return items
