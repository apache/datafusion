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
from rustdoc_trim import trim_rustdoc_code  # noqa: E402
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
        trimmed, line_map = trim_rustdoc_code(src)
        self.assertEqual(trimmed, expected)
        self.assertEqual(line_map, {7: 1, 8: 2, 9: 3, 10: 4, 12: 5})

    def test_handles_crlf_without_splitting_non_newline_separators(self):
        src = '# hidden\r\n## shown\r\nlet s = "a\x0bb\u2028c";\r\n'
        trimmed, line_map = trim_rustdoc_code(src)
        self.assertEqual(trimmed, '# shown\nlet s = "a\x0bb\u2028c";')
        self.assertEqual(line_map, {2: 1, 3: 2})

    def test_preserves_leading_indentation_on_first_kept_line(self):
        src = "# fn wrapper() {\n    let indented = 42;\n# }\n"
        trimmed, line_map = trim_rustdoc_code(src)
        self.assertEqual(trimmed, "    let indented = 42;")
        self.assertEqual(line_map, {2: 1})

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
            (src_dir / "rst_page.rst").write_text(
                "RST Page\n========\n\n"
                ".. code-block:: rust\n\n"
                '   const RST_RAW: &str = r#"\n'
                "   # Configuration in rst\n"
                '   "#;\n',
                encoding="utf-8",
            )
            (src_dir / "index.md").write_text(
                "# Test\n\n"
                "```{toctree}\n"
                "rst_page\n"
                "```\n\n"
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
                "```\n\n"
                "```ignore,rust\n"
                "# let hidden_ignore_first = 0;\n"
                "let ignore_first_kept = 2;\n"
                "```\n"
                "````\n\n"
                "```toml\n"
                "# keep_in_toml\n"
                "max_width = 100\n"
                "```\n\n"
                "````markdown\n"
                "```rust\n"
                "# keep_inside_markdown_example\n"
                "```\n"
                "````\n\n"
                "```{literalinclude} included.rs\n"
                ":language: rust\n"
                "```\n\n"
                "```{parsed-literal}\n"
                "# *emphasis* in parsed literal\n"
                "```\n\n"
                "```{code-block} rust\n"
                ":lineno-start: 10\n"
                ":emphasize-lines: 1, 5\n\n"
                "# let setup_top = 0;\n\n"
                "let unemphasized = 1;\n"
                "# let setup_mid = 99;\n"
                "let emphasized = 2;\n"
                "```\n\n"
                "```{code-block} rust\n"
                ":emphasize-lines: 1\n\n"
                "# let only_hl_hidden = 0;\n"
                "let plain_kept = 1;\n"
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
            self.assertNotIn("highlight-ignore", raw_html)
            self.assertIn("/// ```\n/// let value = 42;\n/// ```", plain)
            self.assertNotIn("hidden_after_inner_fence", plain)
            self.assertNotIn("use std::sync::Arc", plain)
            self.assertIn("let in_note = 1;", plain)
            self.assertNotIn("hidden_ignore_first", plain)
            self.assertIn("let ignore_first_kept = 2;", plain)
            self.assertIn("# keep_in_toml\nmax_width = 100", plain)
            self.assertIn("```rust\n# keep_inside_markdown_example\n```", plain)
            self.assertIn("# Configuration\nenabled = true", plain)
            self.assertIn("<em>emphasis</em> in parsed literal", raw_html)
            hll_lines = [
                html_lib.unescape(re.sub(r"<[^>]+>", "", m))
                for m in re.findall(r'<span class="hll">(.*)', raw_html)
            ]
            self.assertEqual(hll_lines, ["11let emphasized = 2;"])
            self.assertIn(">10</span>", raw_html)
            self.assertIn(">11</span>", raw_html)
            self.assertIn("let plain_kept = 1;", plain)
            self.assertNotIn("only_hl_hidden", plain)
            self.assertNotIn("hidden_in_unclosed_eof_fence", plain)
            self.assertIn("let unclosed = 3;", plain)

            rst_html = (out_dir / "rst_page.html").read_text(encoding="utf-8")
            rst_plain = html_lib.unescape(re.sub(r"<[^>]+>", "", rst_html))
            self.assertIn("# Configuration in rst", rst_plain)


if __name__ == "__main__":
    unittest.main()
