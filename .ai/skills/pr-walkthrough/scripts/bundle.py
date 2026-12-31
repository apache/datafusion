#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

"""Bundles a PR walkthrough into one self-contained HTML file.

Usage: bundle.py <workdir>

Reads <workdir>/walkthrough.js and <workdir>/data.json, and writes
<workdir>/walkthrough.html, which opens straight from disk.

Before writing, it checks every reference in walkthrough.js against data.json:
function keys, `file`/`names` pairs, hunk ids, thread ids, and each `hi`
pattern (it must occur in the code it highlights). Any miss fails the build.
"""

import json
import re
import sys
from pathlib import Path

if len(sys.argv) != 2:
    sys.exit(__doc__)
W = Path(sys.argv[1])
TEMPLATE = Path(__file__).resolve().parent.parent / 'template' / 'index.html'
js = (W / 'walkthrough.js').read_text()
D = json.loads((W / 'data.json').read_text())
errors = []

S = r"""['"]((?:[^'"\\]|\\.)*)['"]"""  # a quoted string
unq = lambda s: s.encode().decode('unicode_escape')


def lines_of(key):
    f, name = key.split(':', 1)
    r = D['fns'][key]
    return D['files'][f]['lines'][r[0] - 1:r[1]]


# Every 'base_x:Name' / 'head_x:Name' string must be a known item.
for k in re.findall(r"""['"]((?:base|head)_\w+:[^'"]+)['"]""", js):
    if k not in D['fns']:
        errors.append(f'unknown function key {k}')
# {k:'key', hi:['pattern', n]}: the pattern must be in that item.
for k, pat in re.findall(r"""['"]?k['"]?\s*:\s*""" + S + r"""\s*,\s*['"]?hi['"]?\s*:\s*\[\s*""" + S, js):
    if k in D['fns'] and not any(unq(pat) in l for l in lines_of(k)):
        errors.append(f'hi pattern {pat!r} not found in {k}')
# {file:'base_x', names:[...], hi:[...]}
for f, names, rest in re.findall(r"""file\s*:\s*['"](\w+)['"]\s*,\s*names\s*:\s*\[([^\]]*)\]([^}]*)""", js):
    keys = [f'{f}:{unq(n)}' for n in re.findall(S, names)]
    for k in keys:
        if k not in D['fns']:
            errors.append(f'unknown function {k}')
    m = re.search(r'hi\s*:\s*\[\s*' + S, rest)
    if m and not any(unq(m.group(1)) in l for k in keys if k in D['fns'] for l in lines_of(k)):
        errors.append(f'hi pattern {m.group(1)!r} not found in {keys}')
for ids in re.findall(r'hunks\s*:\s*\[([^\]]*)\]', js):
    for h in re.findall(S, ids):
        if h not in D['hunks']:
            errors.append(f'unknown hunk {h}')
for ids in re.findall(r'\bth\s*:\s*\[([^\]]*)\]', js):
    for t in re.findall(S, ids):
        if t not in D['threads']:
            errors.append(f'unknown thread {t}')
if '</script' in js.lower():
    errors.append('walkthrough.js must not contain "</script"')
if errors:
    sys.exit('walkthrough.js has broken references:\n  ' + '\n  '.join(errors))

pr = D['pr']
title = f"{pr['repo'].split('/')[-1]} #{pr['number']} walkthrough"
html = TEMPLATE.read_text()
for marker, value in (('@@TITLE@@', title),
                      ('/*@@WALKTHROUGH@@*/', js),
                      ('@@DATA@@', json.dumps(D, separators=(',', ':')).replace('</', '<\\/'))):
    if html.count(marker) != 1:
        sys.exit(f'template must contain {marker} exactly once')
    html = html.replace(marker, value)
(W / 'walkthrough.html').write_text(html)
print(f"wrote {W / 'walkthrough.html'} ({len(html) // 1024} KB)", file=sys.stderr)
