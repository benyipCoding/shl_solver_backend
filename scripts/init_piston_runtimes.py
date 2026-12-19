"""Bootstrap required language runtimes inside a running Piston Docker container.

Usage:
    python scripts/init_piston_runtimes.py [--base-url http://127.0.0.1:2000]
"""
from __future__ import annotations

import argparse
import re
import sys
import httpx

DEFAULT_PACKAGES = ["python", "node", "typescript"]
OPTIONAL_PACKAGES = ["java", "go"]


def _version_tuple(ver: str) -> tuple[int, ...]:
    nums = re.findall(r"\d+", ver)
    return tuple(int(n) for n in nums) if nums else (0,)


def main() -> int:
    parser = argparse.ArgumentParser(description="Install Piston runtimes for Karat mock interviews")
    parser.add_argument("--base-url", default="http://127.0.0.1:2000", help="Piston base URL")
    parser.add_argument("--all", action="store_true", help="Also install Java and Go runtimes")
    args = parser.parse_args()

    base = args.base_url.rstrip("/")
    wanted = list(DEFAULT_PACKAGES) + (OPTIONAL_PACKAGES if args.all else [])

    with httpx.Client(base_url=base, timeout=600.0, trust_env=False) as client:
        installed = client.get("/api/v2/runtimes").json()
        installed_langs = {r["language"] for r in installed}
        print(f"Currently installed runtimes: {sorted(installed_langs)}")

        packages = client.get("/api/v2/packages").json()
        latest_by_lang: dict[str, str] = {}
        for pkg in packages:
            lang = pkg.get("language")
            ver = pkg.get("language_version")
            if lang and ver:
                if lang not in latest_by_lang or _version_tuple(ver) > _version_tuple(latest_by_lang[lang]):
                    latest_by_lang[lang] = ver

        for lang in wanted:
            if lang in installed_langs or (lang == "node" and "javascript" in installed_langs):
                print(f"[SKIP] {lang} already installed")
                continue
            ver = latest_by_lang.get(lang)
            if not ver:
                print(f"[WARN] Package '{lang}' not found in Piston package index")
                continue
            print(f"[INSTALL] {lang}@{ver} ...")
            resp = client.post("/api/v2/packages", json={"language": lang, "version": ver})
            if resp.status_code == 200:
                print(f"[OK] Installed {lang}@{ver}")
            else:
                print(f"[FAIL] {lang}@{ver}: {resp.status_code} {resp.text}")
                return 1

        final_runtimes = client.get("/api/v2/runtimes").json()
        print("Final runtimes:", [f"{r['language']}@{r['version']}" for r in final_runtimes])
    return 0


if __name__ == "__main__":
    sys.exit(main())
