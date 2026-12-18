---
name: pr-walkthrough
description: Build an interactive, step-by-step walkthrough of a DataFusion pull request as one self-contained HTML file. It covers the general algorithm, then how the code works today, then what the PR changes, with clickable diagrams, the real code, and verbatim quotes from the PR discussion. Use when asked for a PR walkthrough, a guided tour of a PR, help understanding a large or unfamiliar PR, or when the author of a complex PR wants to make it easier to review. Not a reviewer: it gives no verdict.
---

# PR Walkthrough

A walkthrough helps a person **understand** a pull request well enough to review it
themselves: judge correctness, follow the change, and weigh the design. It is not
an AI review and not a summary of the diff. Under the
[AI Policy](../../../docs/source/contributor-guide/ai-policy.md), the reviewer still
reads the code and forms their own judgment; the walkthrough gets them there faster,
especially in code they have never touched.

The result is one HTML file that opens from disk. Each screen pairs one diagram or
piece of code with a sentence or two, and you step through with Next and Back.
`examples/pr-27928/` is a complete example
([apache/datafusion#27928](https://github.com/apache/datafusion/pull/27928), a
sort-merge join rewrite). Read its `walkthrough.js` before writing one.

## Principles

These come from building the example with a reviewer new to that code. Follow them.

**Content**

- **Teach before you diff.** Start with the general algorithm on a tiny worked
  example (two 4–5 row tables with cursors, say), then show how this codebase does it
  on the base branch, and only then show what the PR changes.
- **Never invent rationale.** Design decisions, alternatives, risks and evidence come
  only from what the author and reviewers wrote, quoted verbatim and linked. Put
  them in `threads.json`; `build_data.py` rejects any quote that is not verbatim. Your own
  words may explain _mechanics_ (what the code does), briefly, and must never pose as
  the author's reasons.
- **Code is always one click away.** A reviewer needs it later. Never replace code
  with prose. Show whole functions, not snippets without context.
- **Before the PR, show plain code.** In "how it works today", code is the base branch
  without +/− marks, with the lines that matter highlighted (`hi`). Diff marks
  belong only in the chapters about the change.

**Format**

- **A stepper, not a long page.** One focus per screen: a title of six words or fewer
  and one or two sentences. Long text intimidates.
- **Visuals carry the explanation.** Diagrams and code take most of the screen;
  the caption sidebar sits on the left.
- **Quotes on demand.** A step lists its thread ids (`th`); a button opens them.
- **Keep them doing, not reading.** Attention drops on a passive page, so the reader
  acts. On the steps that carry the idea, ask a one-click guess before showing the
  answer: where a row goes, which side moves, what happens first. Leave the rest plain:
  one guess every few steps, not on every one. Guesses test understanding of what the
  walkthrough shows; they never judge the PR or hint at a verdict.

**Interaction** (the engine does all of this; don't break it)

- Every pane is resizable, and sizes persist. Diagrams pan and zoom, and a step can
  zoom to the boxes it is about.
- Clicking a box opens its code in a panel that pushes the layout aside, and the
  diagram slides so the box stays visible.
- In "how it works today", the worked example sits above the flow diagram. Clicking a
  box highlights its part of the example, shows a one-line meaning, and opens its
  highlighted code.
- Every step has **✓ Looks right / ? Question / ! Concern** buttons and a note. They are
  kept in the browser for this PR and head, so stopping halfway loses nothing. **My
  review** collects them into a draft grouped by kind, with code links and markdown to
  copy. The notes are the reader's own words; never prefill them.

**Working with the person**

- If they are present, ask what they want from it, **one short question at a time**:
  are they familiar with this code, and which parts worry them?

## Steps

Keep everything under `target/pr-walkthrough/<PR>/` (git ignores `target/`). The
scripts need `gh` (logged in), `jq` and Python 3.

### 1. Download the PR

```bash
SKILL=.ai/skills/pr-walkthrough
W=target/pr-walkthrough/<PR>
$SKILL/scripts/fetch_pr.sh <PR> $W
```

This writes `pr.json`, `pr.diff`, all comments, reviews and line comments, the issues
the PR closes, and each changed file at the merge base (`base/`) and the head (`head/`).

### 2. Understand it before designing anything

Read the description, the linked issue (it often holds the plan and the profiling),
every human review thread, and the base code's main loop and data structures. Then
read the head. Group the change into 3–5 parts. For each part, note which threads
discuss it, and tag each thread `decision`, `risk`, `alternative`, `evidence` or `status`.

### 3. Pick the quotes: `$W/threads.json`

```json
{
  "files": ["**/sort_merge_join/materializing_stream.rs"],
  "threads": {
    "straddle": {
      "title": "Wrong results when a row's pairs straddle a freeze",
      "kind": "risk",
      "quotes": [
        {
          "src": "6197974942",
          "excerpt": "I found one wrong-results case, ..."
        },
        { "src": "4832844914" },
        { "src": "pr", "from": "Benchmarks:", "to": "For item 3," },
        { "src": "issue:27910" },
        { "src": "code:head_materializing_stream:MIN_COPIED_RUN_LEN" }
      ]
    }
  }
}
```

- `files` (optional) limits which changed files go into the page (globs). Leave out
  generated files and files the walkthrough never shows.
- `src` is a comment id from `outline.md`: `pr` for the description, `issue:<n>` for a
  closed issue, or `code:<file key>:<item>` for an item's doc comment.
- Leave out `excerpt` to quote the whole comment. Give `excerpt` for a verbatim part
  (whitespace may differ), or `from`/`to` markers for a slice.
- `tag` defaults to `author` for the PR author and `reviewer` for anyone else.

### 4. Build the data

```bash
python3 $SKILL/scripts/build_data.py $W
```

This writes `data.json` and `outline.md`. The build fails if a quote isn't verbatim or
the diff doesn't match the downloaded files. `outline.md` lists what `walkthrough.js`
can reference:

- **File keys:** `base_<name>` / `head_<name>`.
- **Item keys:** `head_<name>:Type::method` or `head_<name>:free_fn`, each marked new,
  changed or removed. A method also answers to its bare name when that is unique.
- **Hunk ids:** `<name>:<first new line>`.
- **Comment ids.**

### 5. Write `$W/walkthrough.js`

Copy `examples/pr-27928/walkthrough.js` and replace its content. Write every item key
as a whole string literal, such as `'head_x:Type::name'`, never built from pieces, so the
bundler can check it. The engine runs the file in its own scope and provides:

- **Helpers:** `esc`, `ic` (backticks become `<code>`), `svg(W,H,body,label)`, and
  `graph(W,H,nodes,edges,label,extra)`.
  - A node is `{id,x,y,w,h,t1,t2?,mono?,st?,fn?|sel?}`. `st` is `new`, `chg` or `gone`
    (drawn as the legend shows). `fn` opens that item's code; `sel` makes the box a
    "how it works today" box.
  - An edge is `{id,p:[[x,y],...],l?:[x,y,anchor,text],acc?,noarrow?}`.
- **`benchBars(title, rows, source)`** draws benchmark bars; each row is `{n,a,b,p}`.
- **`D`** is `data.json`. **`FIG`** is an empty object for your diagrams.

It must define:

| Name   | What                                                                                                                                                                                   |
| ------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `META` | `intro:{h1,parts:[...],text}`, `outro:{h1,sub}`, `duo:{example,flow,label}` (FIG names for the worked example and the flow diagram), optional `lang` for highlight.js (default `rust`) |
| `FIG`  | Diagram functions returning SVG. `FIG[META.duo.example](st)` draws the worked example at state `st`. Give the parts `data-id`s so steps can light them                                 |
| `SEL`  | For each `sel` box of the flow diagram: `{m: one-line meaning, st: example state, f: [example data-ids], code: [{k: item key, hi: [pattern, n lines]}]}`                               |
| `S`    | The steps: `{ch, title, text, vis, th?, quiz?}`. In `text`, `` `x` `` makes code and `*x*` makes bold                                                                                  |
| `CH`   | Chapter ids in order, starting with `'Start'`                                                                                                                                          |
| `CHN`  | Chapter id → display name                                                                                                                                                              |

A step's `vis` is one of:

- `{intro:1}` or `{intro:2}`: the opening screen or the closing one.
- `{fig, st?, focus?, zoom?, legend?}`: a diagram, dimming everything outside `focus`;
  `zoom:1` zooms to it.
- `{duo:{st, f}, focus}`: the worked example above the flow diagram.
- `{code:{k:'fns', file, names, hi?, plain?}}`: whole items. `plain:1` hides diff marks.
- `{code:{k:'diff', hunks:[...]}}`: hunks, which can expand by 20 lines.
- `{code:{k:'side', before:{file,names}, after:{file,names}}}`: before and after, in resizable columns.
- `{html: () => '...'}`: anything else, such as `benchBars`.

A step's `quiz` is `{q, options, answer, why, before?}`: a question, two to four short
options, the index of the right one, and a one-line reason shown after any pick. Until
the reader answers, the step's text is hidden and `before` (a `vis`, often the same
figure at an earlier state) is shown instead of `vis`, so the picture must not give the
answer away. Ask about something the step's own figure or code shows, and make the
question match the picture `before` shows. Keys 1 to 9 answer, and "just show me" skips.

### 6. Bundle and test

```bash
python3 $SKILL/scripts/bundle.py $W    # writes $W/walkthrough.html
```

The bundler fails on any unknown item key, hunk id or thread id, and on any `hi`
pattern missing from the code it highlights. Then run the self-test, which renders
every step and clicks every box:

```bash
"/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" --headless --dump-dom \
  "file://$PWD/$W/walkthrough.html#selftest" | grep -A20 '<pre id="selftest">'
```

It prints `ok: N steps` or one line per problem, such as a diagram that throws, a box
with no code, or a highlight that is missing. On Linux, use `google-chrome` or
`chromium`, or open `walkthrough.html#selftest` in any browser.

Then open the file and look at every step at a wide and a narrow width:

- Is each screen readable without zooming?
- Do the clicked boxes stay visible?
- Does every highlight land on the right lines?

A run without errors is not the same as reading well.

### 7. Share

The HTML file stands alone, but it loads fonts and highlight.js, marked and DOMPurify
from public CDNs. Share it however suits the reader. Don't post generated text in the
PR as if it were your own review.

## When the PR changes

Rerun steps 1, 4 and 6. The checks show what moved: hunk ids shift with line
numbers, items can be renamed, and quotes can be edited. Fix `walkthrough.js` and
`threads.json` until the bundle builds. Then refresh any "status" step with the
latest comments.
