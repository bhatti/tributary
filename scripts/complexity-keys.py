#!/usr/bin/env python3
# SPDX-License-Identifier: AGPL-3.0-or-later
"""Reads `cargo clippy --message-format=json` and prints one `key<TAB>score` line per function over
the cognitive complexity limit, for complexity-check.sh. The key is `file::function`, with the
type of the enclosing impl in between for a method (`file::Type::function`, `file::Type@Trait::function`),
so same-named methods of one file stay apart and no line number is in it. A compiler error in the
output prints `!error<TAB>message`: complexity was not measured.
Usage: complexity-keys.py CLIPPY_JSON  (run from the repository root; source paths are relative)."""
import json
import re
import sys

def impl_of(file_name, line_start):
    # The type (and trait) of the impl block holding the function at line_start, or nothing.
    try:
        lines = open(file_name, encoding="utf-8").read().split("\n")
    except OSError:
        return ""
    here = lines[line_start - 1]
    indent = len(here) - len(here.lstrip())
    for text in reversed(lines[: line_start - 1]):
        stripped = text.strip()
        if not stripped or stripped.startswith(("//", "#[")):
            continue
        lead = len(text) - len(text.lstrip())
        if lead >= indent:
            continue
        if stripped == "{" or stripped.startswith("where"):
            continue  # the tail of an impl header that spans lines
        indent = lead
        m = re.match(r"(?:unsafe\s+)?impl\b\s*(.*)", stripped)
        if m:
            rest = re.sub(r"<[^<>]*>", "", re.sub(r"<[^<>]*>", "", m.group(1)))  # generics, two levels
            rest = re.split(r"\bwhere\b|\{", rest)[0].strip()
            trait, _, target = rest.rpartition(" for ")
            target = re.sub(r"[^\w]", "", target.split("::")[-1] if target else rest.split("::")[-1])
            trait = re.sub(r"[^\w]", "", trait.split("::")[-1]) if trait else ""
            return f"{target}@{trait}" if trait else target
        if lead == 0:
            break
    return ""

seen = {}
errors = []
for line in open(sys.argv[1]):
    try:
        m = json.loads(line)
    except ValueError:
        continue
    if m.get("reason") != "compiler-message":
        continue
    msg = m["message"]
    if msg.get("level") == "error":
        errors.append(msg.get("message", "an error"))
        continue
    if (msg.get("code") or {}).get("code") != "clippy::cognitive_complexity":
        continue
    span = next(s for s in msg["spans"] if s["is_primary"])
    text = span["text"][0]["text"] if span["text"] else ""
    name = re.search(r"fn\s+(\w+)", text)
    score = re.search(r"\((\d+)/\d+\)", msg["message"])
    owner = impl_of(span["file_name"], span.get("line_start", 0)) if span.get("line_start") else ""
    key = "::".join(p for p in (span["file_name"], owner, name.group(1) if name else "?") if p)
    seen[key] = score.group(1) if score else "?"
for e in errors:
    print(f"!error\t{e}")
for key in sorted(seen):
    print(f"{key}\t{seen[key]}")
