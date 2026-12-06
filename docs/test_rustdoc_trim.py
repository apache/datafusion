# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

import html as html_lib
import re
import sys
import tempfile
import types
import unittest
from pathlib import Path

DOCS_DIR = Path(__file__).resolve().parent
if str(DOCS_DIR) not in sys.path:
    sys.path.insert(0, str(DOCS_DIR))

import rustdoc_trim  # noqa: E402
from docutils import nodes  # noqa: E402
from rustdoc_trim import process_doctree, trim_rustdoc_code  # noqa: E402
from sphinx.cmd.build import build_main  # noqa: E402


class RustdocTrimTest(unittest.TestCase):
    def test_strips_hidden_lines_and_unescapes_double_hashes(self):
        src = (
            "# use std::sync::Arc;\n"
            "#\n"
            "#\t\n"
            "#   \n"
            "\u00a0# unicode_ws_hidden\n"
            "\n"
            "#[derive(Debug)]\n"
            "## shown_comment\n"
            "    ## indented_escaped\n"
            "##\n"
            "    # let hidden = 1;\n"
            "let visible = 2;\n"
            "\n"
        )
        expected = (
            "#[derive(Debug)]\n"
            "# shown_comment\n"
            "    # indented_escaped\n"
            "#\n"
            "let visible = 2;"
        )
        self.assertEqual(trim_rustdoc_code(src), expected)

    def test_handles_crlf_without_splitting_non_newline_separators(self):
        src = '# hidden\r\n## shown\r\nlet s = "a\x0bb\u2028c";\r\n'
        self.assertEqual(
            trim_rustdoc_code(src),
            '# shown\nlet s = "a\x0bb\u2028c";',
        )

    def test_preserves_leading_indentation_on_first_kept_line(self):
        src = "# fn wrapper() {\n    let indented = 42;\n# }\n"
        self.assertEqual(trim_rustdoc_code(src), "    let indented = 42;")

    def test_process_doctree_normalizes_rust_blocks_and_skips_non_doctest_nodes(self):
        doc = nodes.document("", nodes.Element())
        rust_ignore = nodes.literal_block(
            "# hidden\nlet x = 1;\n",
            "# hidden\nlet x = 1;\n",
            language="ignore,rust",
        )
        unchanged_no_run = nodes.literal_block(
            "let already_clean = 1;",
            "let already_clean = 1;",
            language="rust,no_run",
        )
        rustfmt = nodes.literal_block(
            "# keep\nmax_width = 100\n",
            "# keep\nmax_width = 100\n",
            language="rustfmt",
        )
        included_rs = nodes.literal_block(
            'const S: &str = r#"\n# Configuration\n"#;\n',
            'const S: &str = r#"\n# Configuration\n"#;\n',
            language="rust",
            source="examples/example.rs",
        )
        parsed_literal = nodes.literal_block(
            "# *emphasis*\nlet y = 2;",
            "",
            nodes.Text("# "),
            nodes.emphasis("*emphasis*", "emphasis"),
            nodes.Text("\nlet y = 2;"),
            language="rust",
        )
        doc += rust_ignore
        doc += unchanged_no_run
        doc += rustfmt
        doc += included_rs
        doc += parsed_literal

        process_doctree(None, doc)

        self.assertEqual(rust_ignore["language"], "rust")
        self.assertEqual(rust_ignore.astext(), "let x = 1;")
        self.assertEqual(rust_ignore.rawsource, "let x = 1;")
        self.assertEqual(unchanged_no_run["language"], "rust")
        self.assertEqual(unchanged_no_run.astext(), "let already_clean = 1;")
        self.assertEqual(rustfmt["language"], "rustfmt")
        self.assertEqual(rustfmt.astext(), "# keep\nmax_width = 100\n")
        self.assertEqual(
            included_rs.astext(),
            'const S: &str = r#"\n# Configuration\n"#;\n',
        )
        self.assertEqual(len(parsed_literal.children), 3)
        self.assertIsInstance(parsed_literal.children[1], nodes.emphasis)

    def test_process_doctree_remaps_emphasized_lines_and_linenostart(self):
        doc = nodes.document("", nodes.Element())
        remapped_block = nodes.literal_block(
            "# hidden_top\n\nlet first = 1;\n# hidden_mid\nlet second = 2;\n",
            "# hidden_top\n\nlet first = 1;\n# hidden_mid\nlet second = 2;\n",
            language="rust",
        )
        remapped_block["highlight_args"] = {"hl_lines": [1, 5], "linenostart": 10}

        all_hidden_hl = nodes.literal_block(
            "# hidden_only_hl\nlet kept = 1;\n",
            "# hidden_only_hl\nlet kept = 1;\n",
            language="rust",
        )
        all_hidden_hl["highlight_args"] = {"hl_lines": [1]}

        doc += remapped_block
        doc += all_hidden_hl

        process_doctree(None, doc)

        self.assertEqual(remapped_block.astext(), "let first = 1;\nlet second = 2;")
        self.assertEqual(
            remapped_block["highlight_args"],
            {"hl_lines": [2], "linenostart": 12},
        )
        self.assertEqual(all_hidden_hl["highlight_args"], {})

    def test_incremental_build_invalidates_cached_doctrees_via_env_version(self):
        with tempfile.TemporaryDirectory() as tmp:
            src_dir = Path(tmp) / "source"
            out_dir = Path(tmp) / "build"
            src_dir.mkdir()
            (src_dir / "conf.py").write_text(
                f"import sys\nsys.path.insert(0, {str(DOCS_DIR)!r})\n"
                "extensions = ['myst_parser', 'rustdoc_trim']\n",
                encoding="utf-8",
            )
            (src_dir / "index.md").write_text(
                "# Incremental\n\n```rust\n# let stale_cached = 1;\nlet visible = 2;\n```\n",
                encoding="utf-8",
            )

            legacy_ext = types.ModuleType("rustdoc_trim")
            legacy_ext.setup = lambda app: {
                "parallel_read_safe": True,
                "parallel_write_safe": True,
            }
            sys.modules["rustdoc_trim"] = legacy_ext
            try:
                rc1 = build_main(["-W", "-q", "-b", "html", str(src_dir), str(out_dir)])
            finally:
                sys.modules["rustdoc_trim"] = rustdoc_trim
            self.assertEqual(rc1, 0)
            self.assertIn(
                "stale_cached",
                (out_dir / "index.html").read_text(encoding="utf-8"),
            )

            rc2 = build_main(["-W", "-q", "-b", "html", str(src_dir), str(out_dir)])
            self.assertEqual(rc2, 0)
            rebuilt_html = (out_dir / "index.html").read_text(encoding="utf-8")
            self.assertNotIn("stale_cached", rebuilt_html)
            self.assertIn("visible", rebuilt_html)

    def test_sphinx_myst_end_to_end_fences_and_directives(self):
        with tempfile.TemporaryDirectory() as tmp:
            src_dir = Path(tmp) / "source"
            out_dir = Path(tmp) / "build"
            src_dir.mkdir()
            (src_dir / "conf.py").write_text(
                f"import sys\nsys.path.insert(0, {str(DOCS_DIR)!r})\n"
                "extensions = ['myst_parser', 'rustdoc_trim']\n",
                encoding="utf-8",
            )
            (src_dir / "included.rs").write_text(
                'const RAW: &str = r#"\n# Configuration\nenabled = true\n"#;\n',
                encoding="utf-8",
            )
            (src_dir / "index.md").write_text(
                "# Test\n\n"
                "````rust\n"
                "/// ```\n"
                "# let hidden_after_inner_fence = 1;\n"
                "/// let value = 42;\n"
                "/// ```\n"
                "````\n\n"
                "````{note}\n"
                "```rust,no_run\n"
                "# use std::sync::Arc;\n"
                "let in_note = 1;\n"
                "```\n"
                "````\n\n"
                "````markdown\n"
                "```rust\n"
                "# keep_inside_markdown_example\n"
                "```\n"
                "````\n\n"
                "```{literalinclude} included.rs\n"
                ":language: rust\n"
                "```\n\n"
                "```{code-block} rust\n"
                ":lineno-start: 10\n"
                ":emphasize-lines: 3\n\n"
                "# let setup = 0;\n"
                "let unemphasized = 1;\n"
                "let emphasized = 2;\n"
                "```\n\n"
                "```rust\n"
                "# hidden_in_unclosed_eof_fence\n"
                "let unclosed = 3;\n",
                encoding="utf-8",
            )
            rc = build_main(["-W", "-q", "-b", "html", str(src_dir), str(out_dir)])
            self.assertEqual(rc, 0)
            raw_html = (out_dir / "index.html").read_text(encoding="utf-8")
            plain = html_lib.unescape(re.sub(r"<[^>]+>", "", raw_html))
            self.assertIn("highlight-rust", raw_html)
            self.assertIn("/// ```\n/// let value = 42;\n/// ```", plain)
            self.assertNotIn("hidden_after_inner_fence", plain)
            self.assertNotIn("use std::sync::Arc", plain)
            self.assertIn("let in_note = 1;", plain)
            self.assertIn("```rust\n# keep_inside_markdown_example\n```", plain)
            self.assertIn("# Configuration\nenabled = true", plain)
            hll_lines = [
                html_lib.unescape(re.sub(r"<[^>]+>", "", m))
                for m in re.findall(r'<span class="hll">(.*)', raw_html)
            ]
            self.assertEqual(hll_lines, ["12let emphasized = 2;"])
            self.assertIn(">11</span>", raw_html)
            self.assertNotIn(">10</span>", raw_html)
            self.assertNotIn("hidden_in_unclosed_eof_fence", plain)
            self.assertIn("let unclosed = 3;", plain)


if __name__ == "__main__":
    unittest.main()
