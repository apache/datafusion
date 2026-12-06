# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

from __future__ import annotations

from typing import TYPE_CHECKING

from docutils import nodes

if TYPE_CHECKING:
    from sphinx.application import Sphinx
    from sphinx.util.typing import ExtensionMetadata


def _is_rust_language(language: str) -> bool:
    return "rust" in (token.strip() for token in language.split(","))


def _trim_rustdoc_lines(code: str) -> tuple[str, dict[int, int], int]:
    kept: list[tuple[int, str]] = []
    for lineno, raw_line in enumerate(code.split("\n"), start=1):
        line = raw_line.removesuffix("\r")
        trimmed = line.strip()
        if trimmed.startswith("##"):
            kept.append((lineno, line.replace("##", "#", 1)))
        elif trimmed == "#" or trimmed.startswith("# "):
            continue
        else:
            kept.append((lineno, line))

    start = 0
    while start < len(kept) and not kept[start][1].strip():
        start += 1
    end = len(kept)
    while end > start and not kept[end - 1][1].strip():
        end -= 1

    visible = kept[start:end]
    line_map = {
        orig_lineno: new_lineno
        for new_lineno, (orig_lineno, _) in enumerate(visible, start=1)
    }
    leading_removed = visible[0][0] - 1 if visible else 0
    return "\n".join(text for _, text in visible), line_map, leading_removed


def trim_rustdoc_code(code: str) -> str:
    """Strip hidden `#` lines and unescape `##` lines following rustdoc rules."""
    trimmed, _, _ = _trim_rustdoc_lines(code)
    return trimmed


def process_doctree(app: Sphinx, doctree: nodes.document) -> None:
    for node in doctree.findall(nodes.literal_block):
        # Verbatim file includes (e.g. literalinclude) set 'source' on the node;
        # parsed-literal blocks have rawsource != astext() with inline child nodes.
        if node.get("source") or node.rawsource != node.astext():
            continue
        if not _is_rust_language(node.get("language", "")):
            continue
        raw_text = node.astext()
        trimmed, line_map, leading_removed = _trim_rustdoc_lines(raw_text)
        node["language"] = "rust"
        if trimmed == raw_text:
            continue
        # Sphinx skips Pygments highlighting when rawsource != astext().
        node.rawsource = trimmed
        node[:] = [nodes.Text(trimmed)]
        highlight_args = node.get("highlight_args")
        if isinstance(highlight_args, dict):
            if "hl_lines" in highlight_args:
                remapped = [
                    line_map[line]
                    for line in highlight_args["hl_lines"]
                    if line in line_map
                ]
                if remapped:
                    highlight_args["hl_lines"] = remapped
                else:
                    del highlight_args["hl_lines"]
            linenostart = highlight_args.get("linenostart")
            if (
                leading_removed
                and isinstance(linenostart, int)
                and not isinstance(linenostart, bool)
            ):
                highlight_args["linenostart"] = linenostart + leading_removed


def setup(app: Sphinx) -> ExtensionMetadata:
    app.connect("doctree-read", process_doctree)
    return {
        "env_version": 1,
        "parallel_read_safe": True,
        "parallel_write_safe": True,
    }
