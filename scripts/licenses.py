"""エディタの「ヘルプ → ライセンス情報」に出す一覧（ui/public/licenses.json）を作る。

使い方（リポジトリのルートで）:  python scripts/licenses.py

- Rust の部品: エディタ（ui/src-tauri）に実際に組み込まれるクレート（Windows 向け。ビルドのときだけ使うもの・テスト用は除く）を
  cargo metadata から拾い、手元に取ってあるソース（~/.cargo/registry）の LICENSE などのファイルを読む。
- JavaScript の部品: ui/package.json の dependencies と、その先の dependencies を ui/node_modules から拾う。
- 同じ文面のライセンスは 1 つにまとめる（texts に 1 回だけ入れ、部品からは番号で指す）。

部品を足した・版を上げたら、もう一度動かして、できたファイルをコミットする。
"""

import hashlib
import io
import json
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUT = os.path.join(ROOT, "ui", "public", "licenses.json")
# ライセンスの文面が入っているファイルの名前（大文字小文字は問わない）
NAMES = re.compile(r"^(licen[sc]e|copying|notice|unlicense|copyright)", re.I)
MAX_BYTES = 200_000  # これより大きいファイルは、ライセンスの文面ではないとみなす


def license_files(folder):
    """フォルダの直下の、ライセンスのファイルの (名前, 中身)"""
    found = []
    try:
        names = sorted(os.listdir(folder))
    except OSError:
        return found
    for name in names:
        path = os.path.join(folder, name)
        if not NAMES.match(name) or not os.path.isfile(path) or os.path.getsize(path) > MAX_BYTES:
            continue
        with open(path, "rb") as f:
            text = f.read().decode("utf-8", errors="replace").replace("\r\n", "\n").strip()
        if text:
            found.append((name, text))
    return found


def rust_packages():
    meta = json.loads(
        subprocess.run(
            ["cargo", "metadata", "--format-version", "1", "--filter-platform", "x86_64-pc-windows-msvc"],
            cwd=os.path.join(ROOT, "ui", "src-tauri"),
            capture_output=True,
            check=True,
        ).stdout
    )
    packages = {p["id"]: p for p in meta["packages"]}
    nodes = {n["id"]: n for n in meta["resolve"]["nodes"]}
    seen, stack = set(), [meta["resolve"]["root"]]
    while stack:
        i = stack.pop()
        if i in seen:
            continue
        seen.add(i)
        for dep in nodes[i]["deps"]:
            # kind が None = ふつうの依存（build・dev は、できあがったアプリには入らない）
            if any(k["kind"] is None for k in dep["dep_kinds"]):
                stack.append(dep["pkg"])
    out = []
    for i in seen:
        p = packages[i]
        if p["source"] is None:
            continue  # このリポジトリの中のクレート（etl_engine・etl_editor）
        out.append(
            {
                "kind": "Rust",
                "name": p["name"],
                "version": p["version"],
                "license": p.get("license") or "（ライセンスのファイルを参照）",
                "url": p.get("repository") or p.get("homepage") or f"https://crates.io/crates/{p['name']}",
                "files": license_files(os.path.dirname(p["manifest_path"])),
            }
        )
    return out


def js_packages():
    modules = os.path.join(ROOT, "ui", "node_modules")
    with open(os.path.join(ROOT, "ui", "package.json"), encoding="utf-8") as f:
        stack = list(json.load(f)["dependencies"])
    seen, out = set(), []
    while stack:
        name = stack.pop()
        if name in seen:
            continue
        seen.add(name)
        folder = os.path.join(modules, *name.split("/"))
        try:
            with open(os.path.join(folder, "package.json"), encoding="utf-8") as f:
                p = json.load(f)
        except OSError:
            print(f"注意: {name} が ui/node_modules にありません（npm install の後に動かしてください）", file=sys.stderr)
            continue
        stack.extend(p.get("dependencies", {}))
        repo = p.get("repository")
        url = repo.get("url", "") if isinstance(repo, dict) else (repo or "")
        url = re.sub(r"^git\+", "", url).removesuffix(".git") if url.startswith(("git+", "http")) else ""
        license_ = p.get("license")
        out.append(
            {
                "kind": "JavaScript",
                "name": p["name"],
                "version": p["version"],
                "license": license_ if isinstance(license_, str) else "（ライセンスのファイルを参照）",
                "url": url or p.get("homepage") or f"https://www.npmjs.com/package/{p['name']}",
                "files": license_files(folder),
            }
        )
    return out


def main():
    packages = sorted(rust_packages() + js_packages(), key=lambda p: (p["kind"] != "JavaScript", p["name"].lower(), p["version"]))
    texts, index = [], {}
    for p in packages:
        refs = []
        for name, text in p.pop("files"):
            key = hashlib.sha256(text.encode("utf-8")).hexdigest()
            if key not in index:
                index[key] = len(texts)
                texts.append(text)
            refs.append([name, index[key]])
        p["files"] = refs
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with io.open(OUT, "w", encoding="utf-8", newline="\n") as f:
        json.dump({"packages": packages, "texts": texts}, f, ensure_ascii=False, separators=(",", ":"))
    none = [p["name"] for p in packages if not p["files"]]
    print(f"{len(packages)} 個の部品、{len(texts)} 種類の文面、{os.path.getsize(OUT):,} バイト → {os.path.relpath(OUT, ROOT)}")
    print(f"ライセンスのファイルが見つからなかった部品: {len(none)} 個" + (f"（{', '.join(none[:40])}{' …' if len(none) > 40 else ''}）" if none else ""))


if __name__ == "__main__":
    main()
