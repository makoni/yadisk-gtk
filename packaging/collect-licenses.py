#!/usr/bin/env python3
"""Prints the licenses of all Rust libraries that are linked into the programs."""
import json
import pathlib
import subprocess

PROGRAMS = {"yadiskd", "yadisk-ui", "yadisk-fuse", "yadisk-nautilus"}
NAMES = ("license", "licence", "copying", "copyright", "notice", "unlicense")

target = next(
    line.split()[1]
    for line in subprocess.check_output(["rustc", "-vV"], text=True).splitlines()
    if line.startswith("host:")
)
metadata = json.loads(
    subprocess.check_output(
        ["cargo", "metadata", "--format-version=1", "--locked", "--all-features",
         f"--filter-platform={target}"]
    )
)
packages = {package["id"]: package for package in metadata["packages"]}
nodes = {node["id"]: node for node in metadata["resolve"]["nodes"]}

pending = [key for key, package in packages.items() if package["name"] in PROGRAMS]
linked = set()
while pending:
    key = pending.pop()
    if key in linked:
        continue
    linked.add(key)
    for dep in nodes[key]["deps"]:
        # Not what is used only for tests and builds.
        if any(kind["kind"] is None for kind in dep["dep_kinds"]):
            pending.append(dep["pkg"])

texts = {}
print("The programs contain these Rust libraries:\n")
for package in sorted((packages[key] for key in linked), key=lambda p: (p["name"], p["version"])):
    if package["source"] is None:
        continue
    name = f"{package['name']} {package['version']}"
    print(f"{name}: {package['license'] or 'see the text below'}")
    folder = pathlib.Path(package["manifest_path"]).parent
    for path in sorted(folder.iterdir()):
        if path.is_file() and path.name.lower().startswith(NAMES):
            text = path.read_text(encoding="utf-8", errors="replace").strip()
            texts.setdefault(text, []).append(name)
for text, names in texts.items():
    print(f"\n{'=' * 78}\n{', '.join(names)}\n{'-' * 78}\n{text}")
