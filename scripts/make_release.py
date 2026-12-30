"""配布するもの（インストーラーと samples.zip）を target/dist_files に作る（GitHub には何も送らない）。

使い方（リポジトリのルートで）:  python scripts/make_release.py

- exe に、ビルドした PC のフォルダの名前（ユーザー名が入る）を残さない。残っていたらエラーで止まる。
- できたファイルの SHA-256 も出す。
"""

import getpass
import hashlib
import json
import os
import shutil
import subprocess
import sys
import zipfile

sys.stdout.reconfigure(encoding="utf-8")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
HOME = os.path.expanduser("~")
OUT = os.path.join(ROOT, "target", "dist_files")


def leaks(path):
    """ファイルの中に残っている、ユーザー名の前後の文字（ASCII と UTF-16）"""
    data = open(path, "rb").read()
    found = set()
    for key in (getpass.getuser().encode(), getpass.getuser().encode("utf-16-le")):
        at = data.find(key)
        while at >= 0:
            found.add(data[max(0, at - 12) : at + 70].replace(b"\0", b"").decode("latin-1"))
            at = data.find(key, at + 1)
    return sorted(found)


def mask(path):
    """C の部品（aws-lc など）が残した C:\\Users\\名前 の名前を、同じ長さの x に書き換える（エラー表示用のファイル名だけ。Rust の置き換えの指定が効かないため）"""
    user = getpass.getuser()
    data = open(path, "rb").read()
    count = 0
    for enc in ("ascii", "utf-16-le"):
        for sep in "\\/":
            old = f"Users{sep}{user}".encode(enc)
            count += data.count(old)
            data = data.replace(old, f"Users{sep}{'x' * len(user)}".encode(enc))
    open(path, "wb").write(data)
    print(f"exe の中のユーザー名を {count} か所、伏せました")


def make_samples():
    """samples.zip だけを作る（python scripts/make_release.py --samples）"""
    os.makedirs(OUT, exist_ok=True)
    with zipfile.ZipFile(os.path.join(OUT, "samples.zip"), "w", zipfile.ZIP_DEFLATED) as z:
        # git に入っているファイルだけ（手元で試した書きかけを、配らないように）
        listed = subprocess.run(["git", "-C", ROOT, "ls-files", "-z", "samples"], check=True, capture_output=True).stdout.decode("utf-8")
        for name in sorted(n for n in listed.split("\0") if n):
            z.write(os.path.join(ROOT, name), name)
        z.writestr("samples/データ/帳票/", "")  # CSV を書く例（14章）の書き出し先。空のフォルダは git に入らない


def show(names):
    for f in names:
        path = os.path.join(OUT, f)
        print(f"{os.path.getsize(path) / 1e6:8.1f} MB  {hashlib.sha256(open(path, 'rb').read()).hexdigest()}  {f}")


def main():
    if "--samples" in sys.argv:
        make_samples()
        return show(["samples.zip"])
    version = json.load(open(os.path.join(ROOT, "ui", "src-tauri", "tauri.conf.json"), encoding="utf-8"))["version"]
    cargo = os.environ.get("CARGO_HOME", os.path.join(HOME, ".cargo"))
    # 後に書いたものほど優先される
    flags = [f"--remap-path-prefix={HOME}=~", f"--remap-path-prefix={cargo}=cargo", f"--remap-path-prefix={ROOT}=yosegi", "-Clink-arg=/PDBALTPATH:%_PDB%"]
    env = dict(os.environ, CARGO_ENCODED_RUSTFLAGS="\x1f".join(flags))
    tauri = lambda *args: subprocess.run(["npm", "run", "tauri", *args], cwd=os.path.join(ROOT, "ui"), env=env, check=True, shell=os.name == "nt")
    exe = os.path.join(ROOT, "target", "release", "etl_editor.exe")
    tauri("build", "--", "--no-bundle")
    mask(exe)
    tauri("bundle")
    bad = leaks(exe)
    if bad:
        sys.exit(f"exe に、この PC のフォルダの名前が {len(bad)} 種類残っています:\n  " + "\n  ".join(bad[:15]))
    os.makedirs(OUT, exist_ok=True)
    name = f"Yosegi ETL_{version}_x64-setup.exe"
    shutil.copy(os.path.join(ROOT, "target", "release", "bundle", "nsis", name), OUT)
    make_samples()
    show([name, "samples.zip"])


if __name__ == "__main__":
    main()
