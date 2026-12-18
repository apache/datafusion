#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
# SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
# SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

"""Builds data.json and outline.md for a PR walkthrough.

Usage: build_data.py <workdir>

<workdir> is what fetch_pr.sh downloaded. If <workdir>/threads.json exists, its
quotes are checked: every excerpt must be a verbatim part (ignoring whitespace)
of the comment it cites, or the build fails. The walkthrough shows only what
the PR's author and reviewers wrote; this check is what guarantees it.

outline.md lists the keys walkthrough.js can use: file keys, function keys
(marked new / changed / removed), hunk ids and comment ids.
"""

import fnmatch
import json
import re
import sys
from pathlib import Path

if len(sys.argv) != 2:
    sys.exit(__doc__)
W = Path(sys.argv[1])
pr = json.loads((W / 'pr.json').read_text())
REPO_URL = pr['url'].split('/pull/')[0]
REPO = '/'.join(REPO_URL.split('/')[-2:])
BASE, HEAD = pr.get('mergeBaseOid') or pr['baseRefOid'], pr['headRefOid']
AUTHOR = pr['author']['login']
spec = json.loads((W / 'threads.json').read_text()) if (W / 'threads.json').exists() else {}

# ---------- files: key `base_<alias>` / `head_<alias>` ----------
paths = [f['path'] for f in pr['files']]
if spec.get('files'):
    # `*` matches across folders too, so `**/x.rs` and `native/*.rs` work as expected.
    paths = [p for p in paths if any(fnmatch.fnmatch(p, g) for g in spec["files"])]


def read(side, p):
    f = W / side / p
    try:
        return f.read_text().split('\n') if f.exists() else None
    except UnicodeDecodeError:
        return None


alias, used = {}, set()
for p in paths:
    parts = Path(p).with_suffix('').parts
    for n in range(1, len(parts) + 1):
        a = re.sub(r'\W', '_', '_'.join(parts[-n:]))
        if a not in used:
            break
    alias[p] = a
    used.add(a)

files, lines = {}, {}
for p in paths:
    for side, sha in (('base', BASE), ('head', HEAD)):
        ls = read(side, p)
        if ls is not None:
            k = f'{side}_{alias[p]}'
            files[k] = dict(path=p, sha=sha, lines=ls)
            lines[k] = ls

# ---------- Rust item ranges: `Name` or `Type::name` ----------
DECL = re.compile(r'^(\s*)(?:pub(?:\([^)]*\))?\s+)?(?:(?:async|const|unsafe|extern\s+"C")\s+)*(fn|struct|enum|trait|type|const|static|macro_rules!)\s*([A-Za-z_][A-Za-z0-9_]*)')
IMPL = re.compile(r'^impl(?:<.*?>)?\s+(?:[A-Za-z_:<>\'&, ]+?\s+for\s+)?([A-Za-z_][A-Za-z0-9_]*)')
MOD = re.compile(r'^(?:pub(?:\([^)]*\))?\s+)?mod\s+([A-Za-z_][A-Za-z0-9_]*)\s*\{')


def strip_code(s):
    s = re.sub(r'"(?:[^"\\]|\\.)*"', '""', s)
    s = re.sub(r"'(?:[^'\\]|\\.)'", "''", s)
    i = s.find('//')
    return s if i < 0 else s[:i]


def item_end(ls, i):
    depth, opened = 0, False
    for j in range(i, len(ls)):
        c = strip_code(ls[j])
        depth += c.count('{') - c.count('}')
        opened = opened or '{' in c
        if opened and depth <= 0:
            return j
        if not opened and c.rstrip().endswith(';'):
            return j
    return None


def item_ranges(ls):
    out, bare, ctx, ctx_end = {}, {}, None, -1
    for i, l in enumerate(ls):
        if i > ctx_end:
            ctx = None
        m = IMPL.match(l) or MOD.match(l)
        if m:
            ctx, ctx_end = m.group(1), item_end(ls, i) or len(ls)
            continue
        m = DECL.match(l)
        if not m:
            continue
        indent, _, name = m.groups()
        end = item_end(ls, i)
        if end is None:
            continue
        start = i
        while start > 0 and re.match(r'\s*(///|#\[|//)', ls[start - 1]):
            start -= 1
        r = [start + 1, end + 1]
        key = name if not indent or not ctx else f'{ctx}::{name}'
        out.setdefault(key, r)
        if key != name:
            bare.setdefault(name, []).append(r)
    for name, rs in bare.items():  # `name` alone also works when it is unambiguous
        if len(rs) == 1:
            out.setdefault(name, rs[0])
    return out


fns = {}
for k, ls in lines.items():
    if files[k]['path'].endswith('.rs'):
        for name, r in item_ranges(ls).items():
            fns[f'{k}:{name}'] = r

# ---------- diff: hunk id `<alias>:<first new line>` ----------
hunks, added, removed, mism = {}, {}, {}, 0
cur = h = None
for l in (W / 'pr.diff').read_text().split('\n'):
    if l.startswith('diff --git'):
        p = l.split(' b/', 1)[-1]
        cur = (f'base_{alias[p]}', f'head_{alias[p]}', alias[p]) if p in alias else None
        h = None
        continue
    m = re.match(r'@@ -(\d+)(?:,\d+)? \+(\d+)(?:,\d+)? @@(.*)', l)
    if m:
        if not cur:
            h = None
            continue
        o, n = int(m.group(1)), int(m.group(2))
        bk, hk = (cur[0] if cur[0] in files else None), (cur[1] if cur[1] in files else None)
        hid = f'{cur[2]}:{n}' if n else f'{cur[2]}:-{o}'
        h = hunks[hid] = dict(file=hk or bk, base=bk, header=m.group(3).strip(), lines=[])
        continue
    if h is None or l.startswith(('+++', '---', 'index ', '\\')):
        continue
    t, text = l[:1], l[1:]
    if t == ' ':
        h['lines'].append([' ', text, o, n])
        mism += bool(bk and lines[bk][o - 1] != text) + bool(hk and lines[hk][n - 1] != text)
        o += 1
        n += 1
    elif t == '+':
        h['lines'].append(['+', text, None, n])
        if hk:
            added.setdefault(hk, []).append(n)
            mism += lines[hk][n - 1] != text
        n += 1
    elif t == '-':
        h['lines'].append(['-', text, o, None])
        if bk:
            removed.setdefault(bk, []).append(o)
        o += 1
if mism:
    sys.exit(f'{mism} diff lines do not match the downloaded files: rerun fetch_pr.sh')

# ---------- quote sources ----------
src = {}


def add_src(key, author, date, url, body, where):
    src[str(key)] = dict(author=author, date=date or '', url=url, body=(body or '').replace('\r', ''), where=where)


for c in json.loads((W / 'issue_comments.json').read_text()):
    add_src(c['id'], c['user']['login'], c['created_at'], c['html_url'], c['body'], 'PR conversation')
for c in json.loads((W / 'reviews.json').read_text()):
    if c.get('body'):
        add_src(c['id'], c['user']['login'], c['submitted_at'], c['html_url'], c['body'],
                'review: ' + c['state'].replace('_', ' ').lower())
for c in json.loads((W / 'review_comments.json').read_text()):
    ln = c.get('line') or c.get('original_line')
    add_src(c['id'], c['user']['login'], c['created_at'], c['html_url'], c['body'],
            f"comment on {c['path'].split('/')[-1]}:{ln}")
add_src('pr', AUTHOR, pr.get('createdAt'), pr['url'], pr['body'], 'PR description')
for f in sorted(W.glob('issue-*.json')):
    i = json.loads(f.read_text())
    add_src(f"issue:{i['number']}", i['author']['login'], i.get('createdAt'), i['url'], i['body'],
            f"issue #{i['number']}")
    for c in i.get('comments', []):
        cid = c['url'].rsplit('-', 1)[-1]
        add_src(cid, c['author']['login'], c.get('createdAt'), c['url'], c['body'], f"comment on issue #{i['number']}")


def code_src(key):
    """`code:<file key>:<item>`: the item's doc comment, as written in the PR."""
    k = key[len('code:'):]
    r = fns.get(k)
    if not r:
        sys.exit(f'unknown item in {key}')
    fk = k.split(':', 1)[0]
    doc = [x.strip()[3:].strip() for x in lines[fk][r[0] - 1:r[1]] if x.strip().startswith('///')]
    f = files[fk]
    add_src(key, AUTHOR, '', f"{REPO_URL}/blob/{f['sha']}/{f['path']}#L{r[0]}-L{r[1]}", '\n'.join(doc),
            'code comment in the PR' if fk.startswith('head') else 'code comment on the base branch')


norm = lambda s: re.sub(r'\s+', ' ', s).strip()


def quote(q, tid):
    key = str(q['src'])
    if key.startswith('code:') and key not in src:
        code_src(key)
    if key not in src:
        sys.exit(f'thread {tid}: unknown source {key}')
    c = src[key]
    body, excerpt = c['body'], None
    if 'from' in q:
        a = body.find(q['from'])
        b = body.find(q['to'], a) if q.get('to') else len(body)
        if a < 0 or b < 0:
            sys.exit(f"thread {tid}: marker {q['from'] if a < 0 else q['to']!r} not in {key}")
        excerpt = body[a:b].strip()
    elif 'excerpt' in q:
        excerpt = q['excerpt']
        if norm(excerpt) not in norm(body):
            sys.exit(f'thread {tid}: NOT VERBATIM in {key}: {excerpt[:80]!r}')
    tag = q.get('tag') or ('author' if c['author'] == AUTHOR else 'reviewer')
    return dict(author=c['author'], date=c['date'][:10], url=c['url'], where=c['where'],
                body=excerpt if excerpt is not None else body, excerpt=excerpt is not None, tag=tag)


KINDS = {'decision', 'risk', 'alternative', 'evidence', 'status'}
threads = {}
for tid, t in spec.get('threads', {}).items():
    if t['kind'] not in KINDS:
        sys.exit(f'thread {tid}: kind must be one of {sorted(KINDS)}')
    threads[tid] = dict(title=t['title'], kind=t['kind'], quotes=[quote(q, tid) for q in t['quotes']])

data = dict(
    pr=dict(number=pr['number'], title=pr['title'], url=pr['url'], author=AUTHOR, repo=REPO, repo_url=REPO_URL,
            base=BASE, head=HEAD, base_ref=pr['baseRefName'], additions=pr['additions'], deletions=pr['deletions']),
    files=files, fns=fns, hunks=hunks, added=added, removed=removed, threads=threads,
)
(W / 'data.json').write_text(json.dumps(data, separators=(',', ':')))

# ---------- outline.md: the keys to write walkthrough.js with ----------
out = [f"# #{pr['number']} {pr['title']}", '', f"base {BASE[:10]} ({pr['baseRefName']}), head {HEAD[:10]}", '']
for p in paths:
    a = alias[p]
    bk, hk = f'base_{a}', f'head_{a}'
    out.append(f"## {p}  (keys: {bk if bk in files else '-'} / {hk if hk in files else '-'})")
    adds, rems = set(added.get(hk, [])), set(removed.get(bk, []))
    mine = {k: r for k, r in fns.items() if k.split(':', 1)[0] in (bk, hk)}
    qualified = {(k.split(':', 1)[0], tuple(r)) for k, r in mine.items() if '::' in k}
    # skip the bare alias of a method: its `Type::name` key is listed instead
    names = {k.split(':', 1)[1] for k, r in mine.items() if '::' in k or (k.split(':', 1)[0], tuple(r)) not in qualified}
    for name in sorted(names, key=lambda n: (fns.get(f'{hk}:{n}') or fns.get(f'{bk}:{n}'))[0]):
        b, hd = fns.get(f'{bk}:{name}'), fns.get(f'{hk}:{name}')
        if hd and not b:
            st = 'new'
        elif b and not hd:
            st = 'removed'
        elif hd and adds & set(range(hd[0], hd[1] + 1)) or b and rems & set(range(b[0], b[1] + 1)):
            st = 'changed'
        else:
            continue
        out.append(f"- {st:8} {name}  {hk if hd else bk}:{name}  lines {(hd or b)[0]}-{(hd or b)[1]}")
    for hid, hh in hunks.items():
        if hh['file'] in (bk, hk):
            plus = sum(x[0] == '+' for x in hh['lines'])
            minus = sum(x[0] == '-' for x in hh['lines'])
            out.append(f"- hunk {hid}  +{plus} -{minus}  {hh['header'][:70]}")
    out.append('')
out += ['## Comments (quote source ids)', '']
for k, c in sorted(src.items(), key=lambda kv: kv[1]['date']):
    if not k.startswith('code:'):
        first = norm(c['body'])[:110]
        out.append(f"- `{k}` {c['author']}, {c['date'][:10]}, {c['where']}: {first}")
(W / 'outline.md').write_text('\n'.join(out) + '\n')

print(f"files {len(files)}, items {len(fns)}, hunks {len(hunks)}, threads {len(threads)}, "
      f"data.json {(W / 'data.json').stat().st_size // 1024} KB; see outline.md", file=sys.stderr)
