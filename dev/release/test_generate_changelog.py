# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing,
# software distributed under the License is distributed on an
# "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
# KIND, either express or implied.  See the License for the
# specific language governing permissions and limitations
# under the License.


import runpy
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from types import SimpleNamespace


SCRIPT = Path(__file__).with_name("generate-changelog.py")
PRINT_PULLS = runpy.run_path(str(SCRIPT))["print_pulls"]


class TestPrintPulls(unittest.TestCase):
    def render(self, author, git_author_name):
        pull = SimpleNamespace(number=13794, title="Example change")
        commit = SimpleNamespace(
            author=author,
            commit=SimpleNamespace(
                author=SimpleNamespace(name=git_author_name)
            ),
        )
        output = StringIO()
        with redirect_stdout(output):
            PRINT_PULLS("apache/datafusion", "Fixed bugs", [(pull, commit)])
        return output.getvalue()

    def test_unlinked_github_author_uses_git_author_name(self):
        output = self.render(None, "mertak-synnada")
        self.assertIn("(mertak-synnada)", output)
        self.assertEqual(output.count("- Example change"), 1)

    def test_linked_github_author_uses_github_login(self):
        output = self.render(
            SimpleNamespace(login="alice"),
            "Alice Example",
        )
        self.assertIn("(alice)", output)
        self.assertEqual(output.count("- Example change"), 1)
        self.assertNotIn("(Alice Example)", output)


if __name__ == "__main__":
    unittest.main()
