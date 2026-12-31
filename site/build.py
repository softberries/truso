#!/usr/bin/env python3
"""Builds the Truso website into site/dist/.

    python3 site/build.py

Needs Python 3.12 or later and nothing else. It renders the Markdown pages of
site/content/, and the landing, features, examples and benchmarks pages from
site/data/site.json and the templates in this file. It fails if a link between
pages points at a page or a heading that does not exist.
"""

import html
import json
import re
import shutil
import sys
from pathlib import Path

SITE = Path(__file__).resolve().parent
ROOT = SITE.parent
DIST = SITE / "dist"
DATA = json.loads((SITE / "data" / "site.json").read_text())
REPO = DATA["repo"]

esc = html.escape


# ---------------------------------------------------------------- Markdown

def slug(text):
    """The anchor GitHub gives a heading."""
    text = re.sub(r"`", "", text).strip().lower()
    text = re.sub(r"[^\w\- ]", "", text)
    return text.replace(" ", "-")


def inline(text):
    """Inline Markdown to HTML: code, links, bold, emphasis."""
    out = []
    pos = 0
    for m in re.finditer(r"`([^`]+)`", text):
        out.append(_inline_plain(text[pos:m.start()]))
        out.append(f"<code>{esc(m.group(1))}</code>")
        pos = m.end()
    out.append(_inline_plain(text[pos:]))
    return "".join(out)


def _inline_plain(text):
    text = esc(text, quote=False)
    text = re.sub(r"\[([^\]]+)\]\(([^)\s]+)\)", lambda m: f'<a href="{page_href(m.group(2))}">{m.group(1)}</a>', text)
    text = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", text)
    text = re.sub(r"(?<![\w*])\*([^*\s][^*]*)\*(?![\w*])", r"<em>\1</em>", text)
    return text


def page_href(href):
    """A link to another content page becomes a link to its HTML."""
    m = re.fullmatch(r"([\w\-]+)\.md(#[\w\-]+)?", href)
    if m:
        return f"{m.group(1)}.html{m.group(2) or ''}"
    return href


KEYWORDS = {
    "rust": "as async await const else enum fn for if impl in let match mod mut pub return self Self static struct "
            "trait type use where while",
    "bash": "do done export for if in then fi until while",
}


def highlight(code, lang):
    """A light highlighter: comments, strings and keywords."""
    if lang not in ("rust", "bash", "toml", "yaml", "sh"):
        return esc(code)
    lang = "bash" if lang == "sh" else lang
    comment = r"//[^\n]*" if lang == "rust" else r"(?:(?<=\s)|^)#[^\n]*"
    string = r'"(?:[^"\\\n]|\\.)*"' + ("" if lang == "rust" else r"|'[^'\n]*'")
    words = KEYWORDS.get(lang, "")
    keyword = r"\b(?:" + "|".join(words.split()) + r")\b" if words else r"(?!x)x"
    pattern = re.compile(f"(?P<c>{comment})|(?P<s>{string})|(?P<k>{keyword})", re.M)
    out, pos = [], 0
    for m in pattern.finditer(code):
        out.append(esc(code[pos:m.start()]))
        kind = m.lastgroup
        out.append(f'<span class="tok-{kind}">{esc(m.group())}</span>')
        pos = m.end()
    out.append(esc(code[pos:]))
    return "".join(out)


def code_block(code, lang):
    label = {"bash": "Shell", "sh": "Shell", "rust": "Rust", "text": "Output", "toml": "TOML", "yaml": "YAML"}.get(lang, "")
    head = f'<div class="code-head"><span>{label}</span>' if label else '<div class="code-head"><span></span>'
    copy = "" if lang == "text" else '<button type="button" class="copy">Copy</button>'
    kind = "output" if lang == "text" else "source"
    return (f'<figure class="code code-{kind}">{head}{copy}</div>'
            f'<pre><code>{highlight(code, lang)}</code></pre></figure>')


def render_markdown(text):
    """Markdown to (html, headings). Covers what the pages of site/content use."""
    lines = text.split("\n")
    out, headings = [], []
    i, n = 0, len(lines)

    def paragraph_end(j):
        return (j >= n or not lines[j].strip() or lines[j].startswith(("#", "```", "|", "> "))
                or re.match(r"(\s*[-*] |\s*\d+\. )", lines[j]))

    while i < n:
        line = lines[i]
        if not line.strip() or re.fullmatch(r"\s*<!--.*-->\s*", line):
            i += 1
        elif line.startswith("```"):
            fence = re.match(r"`+", line).group()
            lang = line[len(fence):].strip()
            j = i + 1
            while j < n and not lines[j].startswith(fence):
                j += 1
            out.append(code_block("\n".join(lines[i + 1:j]), lang))
            i = j + 1
        elif line.startswith("#"):
            level = len(line) - len(line.lstrip("#"))
            title = line[level:].strip()
            anchor = slug(title)
            headings.append((level, title, anchor))
            out.append(f'<h{level} id="{anchor}">{inline(title)}'
                       f'<a class="anchor" href="#{anchor}" aria-label="Link to this section">#</a></h{level}>')
            i += 1
        elif line.startswith("|"):
            rows = []
            while i < n and lines[i].startswith("|"):
                rows.append([c.strip() for c in lines[i].strip().strip("|").split("|")])
                i += 1
            head, body = rows[0], rows[2:]
            out.append('<div class="table-wrap"><table><thead><tr>'
                       + "".join(f"<th>{inline(c)}</th>" for c in head) + "</tr></thead><tbody>"
                       + "".join("<tr>" + "".join(f"<td>{inline(c)}</td>" for c in r) + "</tr>" for r in body)
                       + "</tbody></table></div>")
        elif re.match(r"([-*] |\d+\. )", line):
            ordered = line[0].isdigit()
            items = []
            while i < n and (re.match(r"([-*] |\d+\. )", lines[i]) or (lines[i].startswith("  ") and items)
                             or (not lines[i].strip() and i + 1 < n and lines[i + 1].startswith("  ") and items)):
                if re.match(r"([-*] |\d+\. )", lines[i]):
                    items.append([re.sub(r"^([-*] |\d+\. )", "", lines[i])])
                else:
                    items[-1].append(lines[i][2:] if lines[i].startswith("  ") else "")
                    if lines[i].startswith("   "):
                        items[-1][-1] = lines[i][3:] if ordered else lines[i][2:]
                i += 1
            tag = "ol" if ordered else "ul"
            rendered = []
            for item in items:
                body = "\n".join(item)
                if "```" in body or "\n\n" in body:
                    rendered.append(f"<li>{render_markdown(body)[0]}</li>")
                else:
                    rendered.append(f"<li>{inline(' '.join(s.strip() for s in item))}</li>")
            out.append(f"<{tag}>{''.join(rendered)}</{tag}>")
        elif line.startswith("> "):
            quote = []
            while i < n and lines[i].startswith(">"):
                quote.append(lines[i][1:].strip())
                i += 1
            out.append(f"<blockquote><p>{inline(' '.join(quote))}</p></blockquote>")
        else:
            para = [line.strip()]
            i += 1
            while not paragraph_end(i):
                para.append(lines[i].strip())
                i += 1
            out.append(f"<p>{inline(' '.join(para))}</p>")
    return "\n".join(out), headings


def read_page(path):
    text = path.read_text()
    meta = {}
    m = re.match(r"---\n(.*?)\n---\n", text, re.S)
    if m:
        for row in m.group(1).split("\n"):
            key, _, value = row.partition(":")
            meta[key.strip()] = value.strip()
        text = text[m.end():]
    body, headings = render_markdown(text)
    return {"slug": path.stem, "meta": meta, "body": body, "headings": headings}


# ---------------------------------------------------------------- Layout

NAV = [("docs/quickstart.html", "Docs"), ("features.html", "Features"), ("examples.html", "Examples"),
       ("benchmarks.html", "Benchmarks"), ("blog/index.html", "Blog")]

THEME_SCRIPT = ("<script>(function(){try{var t=localStorage.getItem('truso-theme');"
                "if(t==='light'||t==='dark')document.documentElement.dataset.theme=t}catch(e){}})()</script>")


def layout(title, description, body, depth=0, current="", cls=""):
    up = "../" * depth
    links = "".join(
        f'<a href="{up}{href}"{" aria-current=\"page\"" if label == current else ""}>{label}</a>' for href, label in NAV)
    return f"""<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{esc(title)}</title>
<meta name="description" content="{esc(description)}">
<meta name="color-scheme" content="light dark">
{THEME_SCRIPT}
<link rel="stylesheet" href="{up}assets/style.css">
<link rel="icon" href="{up}assets/mark.svg" type="image/svg+xml">
</head>
<body class="{cls}">
<a class="skip" href="#main">Skip to content</a>
<header class="top">
  <a class="brand" href="{up}index.html"><img src="{up}assets/mark.svg" alt="" width="26" height="26">Truso</a>
  <nav aria-label="Main">{links}<a href="{REPO}">GitHub</a></nav>
  <button type="button" class="theme" aria-label="Switch between light and dark">
    <svg viewBox="0 0 20 20" width="18" height="18" aria-hidden="true"><circle cx="10" cy="10" r="7.25" fill="none" stroke="currentColor" stroke-width="1.5"/><path d="M10 2.75a7.25 7.25 0 0 0 0 14.5z" fill="currentColor"/></svg>
  </button>
</header>
<main id="main">
{body}
</main>
<footer class="foot">
  <p>Truso is open source under Apache-2.0, and pre-release: nothing is published to a package registry yet.</p>
  <p><a href="{up}docs/quickstart.html">Quickstart</a><a href="{up}docs/deploy.html">Deploy</a><a href="{up}benchmarks.html">Benchmarks</a><a href="{REPO}">Source</a></p>
  <p class="name">Named after a Viking-age trading post near today's Elbląg. A Softberries project.</p>
</footer>
<script src="{up}assets/site.js"></script>
</body>
</html>
"""


def doc_page(page, pages):
    side = "".join(
        f'<li><a href="{p["slug"]}.html"{" aria-current=\"page\"" if p is page else ""}>{esc(p["meta"]["title"])}</a></li>'
        for p in pages)
    toc = "".join(f'<li><a href="#{a}">{inline(t)}</a></li>' for level, t, a in page["headings"] if level == 2)
    index = pages.index(page)
    prev_next = '<nav class="prev-next" aria-label="Pages">'
    if index > 0:
        p = pages[index - 1]
        prev_next += f'<a class="prev" href="{p["slug"]}.html"><span>Previous</span>{esc(p["meta"]["title"])}</a>'
    if index + 1 < len(pages):
        p = pages[index + 1]
        prev_next += f'<a class="next" href="{p["slug"]}.html"><span>Next</span>{esc(p["meta"]["title"])}</a>'
    prev_next += "</nav>"
    body = f"""<div class="doc">
<aside class="doc-side"><p>Docs</p><ul>{side}</ul></aside>
<article class="prose">
<h1>{esc(page["meta"]["title"])}</h1>
<p class="lede">{esc(page["meta"]["description"])}</p>
{page["body"]}
{prev_next}
</article>
<aside class="doc-toc"><p>On this page</p><ul>{toc}</ul></aside>
</div>"""
    return layout(f'{page["meta"]["title"]} - Truso', page["meta"]["description"], body, depth=1, current="Docs")


# ---------------------------------------------------------------- Pages from data

JOURNAL = [
    ("cmd", "truso send counter demo '{\"Add\":{\"amount\":1}}'", ""),
    ("out", "seq=3", '{"value":1}'),
    ("cmd", "truso send counter demo '{\"Add\":{\"amount\":2}}'", ""),
    ("out", "seq=6", '{"value":3}'),
    ("cmd", "truso send counter demo '{\"Add\":{\"amount\":3}}'", ""),
    ("out", "seq=9", '{"value":6}'),
    ("kill", "kill -9 $COUNTER_PID", "the node is gone"),
    ("cmd", "truso send counter demo '{\"Add\":{\"amount\":4}}'", "waits in storage"),
    ("cmd", "truso send counter demo '{\"Add\":{\"amount\":5}}'", "waits in storage"),
    ("cmd", "truso send counter demo '{\"Add\":{\"amount\":6}}'", "waits in storage"),
    ("kill", "rm -r $TRUSO_STATE_DIR", "its local state is gone too"),
    ("start", "counter", "a new node reads the journal"),
    ("out", "seq=12", '{"value":10}'),
    ("out", "seq=15", '{"value":15}'),
    ("out", "seq=18", '{"value":21}'),
]

AGENT_CODE = '''fn handle(state: &State, input: Input<Command>, ctx: &mut Ctx) -> Decision<Event> {
    match input {
        Input::Command(Command::Greet(name)) => {
            let prompt = format!("Write a one-line greeting for {name}.");
            // Journaled as an intent first. The node makes the call after the commit.
            let call = ctx.call_llm(LlmRequest::prompt("fake", prompt, 256));
            Decision::Accept(vec![Event::Asked { call, name }])
        }
        Input::LlmResult(result) => {
            let Some(name) = state.pending.get(&result.call_id) else {
                return Decision::Reject("unknown call".to_owned());
            };
            ctx.emit(&Greeting {
                name: name.clone(),
                count: state.greetings.get(name).copied().unwrap_or(0) + 1,
                greeting: result.text(),
            });
            Decision::Accept(vec![Event::Greeted(result.call_id)])
        }
        _ => Decision::Reject("unsupported input".to_owned()),
    }
}

fn apply(state: &mut State, event: &Event) {
    match event {
        Event::Asked { call, name } => {
            state.pending.insert(call.clone(), name.clone());
        }
        Event::Greeted(call) => {
            if let Some(name) = state.pending.remove(call) {
                *state.greetings.entry(name).or_default() += 1;
            }
        }
        Event::Failed(call) => drop(state.pending.remove(call)),
    }
}'''


def fmt(value):
    if value >= 1000:
        return f"{value:,.0f}".replace(",", "\u202f")
    if value >= 100:
        return f"{value:.0f}"
    return f"{value:.1f}" if value >= 10 else f"{value:.2f}"


def chart(metric, series, compact=False):
    top = max(metric["values"])
    rows = []
    for k, (name, value, rng) in enumerate(zip(series, metric["values"], metric["ranges"])):
        width = max(value / top * 100, 0.4)
        kind = "truso" if k < 2 else "base"
        title = f"median {value}, range {rng}"
        rows.append(f'<div class="bar-row" title="{title}"><span class="bar-name">{name}</span>'
                    f'<span class="bar-track"><span class="bar bar-{kind}" style="width:{width:.2f}%"></span></span>'
                    f'<span class="bar-value">{fmt(value)}</span></div>')
    note = "" if compact else f'<p class="chart-note">{esc(metric["note"])}. Ranges: ' + "; ".join(
        f"{s} {r}" for s, r in zip(series, metric["ranges"])) + ".</p>"
    return (f'<figure class="chart"><figcaption>{esc(metric["name"])} <span>{metric["unit"]}, '
            f'{metric["better"]} is better</span></figcaption>{"".join(rows)}{note}</figure>')


def landing():
    journal = "".join(
        f'<li class="j-{kind}"><span class="j-a">{esc(a)}</span><span class="j-b">{esc(b)}</span></li>'
        for kind, a, b in JOURNAL)
    groups = "".join(
        f'<div class="fgroup"><h3>{esc(g["name"])}</h3><ul>'
        + "".join(f'<li>{esc(i["name"])}</li>' for i in g["items"] if i["status"] == "works") + "</ul></div>"
        for g in DATA["feature_groups"])
    bench = DATA["benchmarks"]
    body = f"""<section class="hero">
  <div class="hero-text">
    <h1>Agents that go on where the journal ends</h1>
    <p class="lede">Truso is a runtime for durable, stateful AI agents, written in Rust. Each agent keeps its own state and writes every step to a journal in Kafka or PostgreSQL. Kill the process, lose the machine, deploy a new version: the agent picks up from its last record.</p>
    <p class="actions"><a class="button" href="docs/quickstart.html">Run the quickstart</a><a class="quiet" href="docs/first-agent.html">Read an agent's code</a></p>
    <p class="status">Pre-release. Tested on one machine so far; see <a href="#limits">the limits</a>.</p>
  </div>
  <div class="journal" aria-label="A counter agent is killed and rebuilt from its journal">
    <div class="journal-head"><span>agent <code>counter/demo</code></span><button type="button" class="replay">Replay</button></div>
    <ol>{journal}</ol>
    <p class="journal-foot">The outputs of a real run of the quickstart. The total goes on from 6 to 10: nothing lost, nothing counted twice.</p>
  </div>
</section>

<section class="band" id="crash">
  <h2>What a crash can repeat, stated exactly</h2>
  <dl class="exact">
    <div><dt>A command</dt><dd>is applied once. Its journal record, its outputs and the reader's progress are one transaction.</dd></div>
    <div><dt>An LLM call</dt><dd>that was pending may be made again, more than once after several crashes. Its answer is journaled and delivered once.</dd></div>
    <div><dt>A tool call</dt><dd>follows what its tool declares: retried with the same idempotency key, never run twice, or asked first whether it took effect.</dd></div>
    <div><dt>A node that comes back late</dt><dd>is fenced. One node owns a partition, and the writes of a former owner are refused.</dd></div>
  </dl>
</section>

<section class="split" id="agent">
  <div class="split-text">
    <h2>An agent is a state and two functions</h2>
    <p><code>handle</code> reads an input and decides: which events to record, which calls to ask for. It never calls an LLM itself. It asks, and the runtime journals the request before making the call.</p>
    <p><code>apply</code> changes the state from an event. It is deterministic, so replaying the journal always gives the same state.</p>
    <p>A node is your own Rust binary that registers your agents. There is no server to install besides the storage you already run.</p>
    <p><a class="quiet" href="docs/first-agent.html">Go through this agent step by step</a></p>
  </div>
  {code_block(AGENT_CODE, "rust")}
</section>

<section class="band" id="features">
  <h2>What is built</h2>
  <div class="fgroups">{groups}</div>
  <p><a class="quiet" href="features.html">Every feature, with where its code and tests are</a></p>
</section>

<section class="plain" id="backends">
  <h2>Kafka or PostgreSQL</h2>
  <p class="measure">The same agents run on either. Pick the one you already operate.</p>
  <div class="table-wrap"><table>
    <thead><tr><th></th><th>Kafka</th><th>PostgreSQL</th></tr></thead>
    <tbody>
      <tr><td>A killed node is noticed after</td><td>45 s by default</td><td>10 s by default</td></tr>
      <tr><td>Kill to first output, measured with the defaults</td><td>45.4 s</td><td>10.3 s</td></tr>
      <tr><td>The same with a 6 s timeout, last of 40 outputs</td><td colspan="2">7 to 14 s, in the deployment tests</td></tr>
      <tr><td>Peak throughput, one node</td><td>4209 commands/s</td><td>1858 commands/s</td></tr>
      <tr><td>Stored per step</td><td>744 bytes</td><td>1985 bytes</td></tr>
      <tr><td>Connection security</td><td>plaintext only today</td><td>TLS in the driver, not yet run in tests</td></tr>
    </tbody>
  </table></div>
</section>

<section class="band" id="benchmarks">
  <h2>What the journal costs</h2>
  <p class="measure">Measured against a naive service that keeps one PostgreSQL row per agent, and an in-memory floor. Both do less than Truso: no journal, no command log, no deduplication. Truso is slower and larger than both, and this is by how much.</p>
  <div class="charts">{chart(bench["metrics"][0], bench["series"], True)}{chart(bench["metrics"][3], bench["series"], True)}</div>
  <p><a class="quiet" href="benchmarks.html">All figures, with ranges and caveats</a></p>
</section>

<section class="plain" id="deploy">
  <h2>Run it your way</h2>
  <div class="ways">
    <div><h3>An image of your node</h3><p>One Dockerfile builds any node of the workspace together with the <code>truso</code> command line.</p></div>
    <div><h3>Docker Compose</h3><p>Storage, two nodes and the HTTP gateway on one host.</p></div>
    <div><h3>Kubernetes</h3><p>A Helm chart for nodes and the gateway, with storage of your own. Kubernetes 1.34 or later.</p></div>
  </div>
  <p class="measure">Each has a test that kills a node and checks that every command still has exactly one output.</p>
  <p><a class="quiet" href="docs/deploy.html">Read the deploy page</a></p>
</section>

<section class="band" id="limits">
  <h2>Limits today</h2>
  <ul class="limits">
    <li>Everything was run on one machine: macOS on arm64 with Docker Desktop. No Linux host, no amd64 image, no cluster of several machines yet.</li>
    <li>Kafka connections are plaintext. There is no TLS or SASL setting, so Confluent Cloud and Amazon MSK with TLS or IAM are out of reach.</li>
    <li>No test has called a real LLM provider. The Anthropic and OpenAI wire formats were exercised against a scripted local server.</li>
    <li>The gateway is HTTP. There is no gRPC API.</li>
    <li>Nothing is published: no crate, no package, no image, no chart repository.</li>
  </ul>
</section>"""
    return layout("Truso - durable, stateful AI agents on Kafka or PostgreSQL",
                  "A runtime for durable, stateful AI agents, written in Rust. Every step is journaled in Kafka or "
                  "PostgreSQL, and an agent goes on after a crash from where the journal ends.", body, cls="home")


def features_page():
    parts = []
    for g in DATA["feature_groups"]:
        rows = "".join(
            f'<tr><td><strong>{esc(i["name"])}</strong></td><td>{esc(i["text"])}</td>'
            f'<td><span class="pill pill-{"yes" if i["status"] == "works" else "no"}">{esc(i["status"])}</span></td>'
            f'<td>{("<a href=" + chr(34) + REPO + "/tree/main/" + i["where"] + chr(34) + "><code>" + esc(i["where"]) + "</code></a>") if i["where"] else ""}</td></tr>'
            for i in g["items"])
        parts.append(f'<h2 id="{slug(g["name"])}">{esc(g["name"])}</h2><div class="table-wrap"><table class="features">'
                     f'<thead><tr><th>Feature</th><th>What it is</th><th>Status</th><th>Where to look</th></tr></thead>'
                     f'<tbody>{rows}</tbody></table></div>')
    body = f"""<article class="prose wide">
<h1>Features</h1>
<p class="lede">What Truso does today, and what it does not. Everything marked as working is built and tested on both Kafka and PostgreSQL.</p>
{"".join(parts)}
</article>"""
    return layout("Features - Truso", "What Truso does today and what is not built, with where the code and tests are.",
                  body, current="Features")


def examples_page():
    cards = []
    for e in DATA["examples"]:
        run = code_block(e["run"], "bash") if e["run"] else ""
        cards.append(f'<section class="example" id="{e["name"]}"><h2><a href="{REPO}/tree/main/{e["path"]}">{esc(e["name"])}</a></h2>'
                     f'<p>{esc(e["text"])}</p><p class="shows"><strong>Shows:</strong> {esc(e["shows"])}</p>{run}</section>')
    body = f"""<article class="prose wide">
<h1>Examples</h1>
<p class="lede">Six agents in the repository, from the smallest to a whole application. A node reads its storage from the environment; the <a href="docs/quickstart.html">quickstart</a> sets it up and runs the first three.</p>
{"".join(cards)}
</article>"""
    return layout("Examples - Truso", "The example agents in the Truso repository and what each one shows.", body,
                  current="Examples")


def benchmarks_page():
    b = DATA["benchmarks"]
    charts = "".join(chart(m, b["series"]) for m in b["metrics"])
    recovery = "".join(f'<tr><td>{esc(r["case"])}</td><td>{esc(r["kafka"])}</td><td>{esc(r["postgres"])}</td></tr>'
                       for r in b["recovery"])
    body = f"""<article class="prose wide">
<h1>Benchmarks</h1>
<p class="lede">One run on one machine, against two baselines that do less than Truso. The point is to show what the journal costs, not to win.</p>
<h2 id="how-to-read-this">How to read this</h2>
<ul>
<li>Apple M3 Max, 14 cores. The load driver, the node and the storage servers ran on the same machine. No real LLM provider and no other product was measured.</li>
<li>Truso ran as one node with 8 partitions. The naive service keeps one PostgreSQL row per agent; the floor keeps everything in memory. Neither has a journal, a command log or deduplication.</li>
<li>A Truso latency ends when the command's output is read from the outputs stream, after storage, node, storage and reader. A baseline latency ends at its HTTP response.</li>
<li>The Kafka broker does not fsync on every write and PostgreSQL does, so the two are not equally durable against power loss.</li>
<li>Each figure is the median of 3 or 5 runs; hover a bar or read the note under a chart for the range.</li>
<li>The result is marked incomplete: one cell, recovery of 1&nbsp;000&nbsp;000 records from an empty directory on PostgreSQL, has 1 of 3 runs. It is not shown here.</li>
</ul>
<h2 id="figures">Figures</h2>
<div class="charts tall">{charts}</div>
<h2 id="recovery-itself">Recovery itself</h2>
<p>In the last chart almost all of Truso's time is the wait until the storage treats the killed node as gone. The rebuilding of state, for the slowest partition, with a journal of 100&nbsp;000 records:</p>
<div class="table-wrap"><table><thead><tr><th></th><th>Kafka</th><th>PostgreSQL</th></tr></thead><tbody>{recovery}</tbody></table></div>
<h2 id="storage">Storage</h2>
<p>With 100&nbsp;000 agents, Truso stored 744 bytes per step on Kafka and 1985 bytes on PostgreSQL. The naive service stored 59 bytes per step, as it keeps only the current row.</p>
<h2 id="full-result">The full result</h2>
<p>Every cell, the server settings, the runs that failed and all caveats are in <a href="{REPO}/blob/main/{b["source"]}"><code>{b["source"]}</code></a>. The harness is in <code>benches/</code>, so the figures can be reproduced.</p>
</article>"""
    return layout("Benchmarks - Truso", "What Truso's journal costs in throughput, latency, memory and recovery time, "
                  "against a naive service and an in-memory floor.", body, current="Benchmarks")


def post_page(post):
    body = f"""<article class="prose wide post">
<p class="date">{esc(post["meta"]["date"])}</p>
<h1>{esc(post["meta"]["title"])}</h1>
<p class="lede">{esc(post["meta"]["description"])}</p>
{post["body"]}
</article>"""
    return layout(f'{post["meta"]["title"]} - Truso', post["meta"]["description"], body, depth=1, current="Blog")


def blog_index(posts):
    items = "".join(
        f'<section class="example post-item"><p class="date">{esc(p["meta"]["date"])}</p>'
        f'<h2><a href="{p["slug"]}.html">{esc(p["meta"]["title"])}</a></h2><p>{esc(p["meta"]["description"])}</p></section>'
        for p in posts)
    body = f'<article class="prose wide"><h1>Blog</h1>{items}</article>'
    return layout("Blog - Truso", "Posts about Truso.", body, depth=1, current="Blog")


# ---------------------------------------------------------------- Build

def check_links(written):
    """Every relative link must point at a page that exists, and at an id in it."""
    ids = {path: set(re.findall(r'id="([^"]+)"', text)) for path, text in written.items()}
    problems = []
    for path, text in written.items():
        for href in re.findall(r'href="([^"]+)"', text):
            if re.match(r"(https?:|mailto:)", href):
                continue
            target, _, anchor = href.partition("#")
            dest = (path.parent / target).resolve() if target else path
            if dest.suffix == ".html":
                if dest not in written:
                    problems.append(f"{path.relative_to(DIST)}: no page {href}")
                elif anchor and anchor not in ids[dest]:
                    problems.append(f"{path.relative_to(DIST)}: no heading {href}")
            elif not dest.exists():
                problems.append(f"{path.relative_to(DIST)}: no file {href}")
    return problems


def main():
    if DIST.exists():
        shutil.rmtree(DIST)
    (DIST / "docs").mkdir(parents=True)
    (DIST / "blog").mkdir()
    shutil.copytree(SITE / "theme", DIST / "assets")
    pages = sorted((read_page(p) for p in (SITE / "content").glob("*.md")), key=lambda p: int(p["meta"]["order"]))
    written = {
        DIST / "index.html": landing(),
        DIST / "features.html": features_page(),
        DIST / "examples.html": examples_page(),
        DIST / "benchmarks.html": benchmarks_page(),
    }
    for page in pages:
        written[DIST / "docs" / f'{page["slug"]}.html'] = doc_page(page, pages)
    posts = sorted((read_page(p) for p in (SITE / "posts").glob("*.md")), key=lambda p: p["meta"]["date"], reverse=True)
    written[DIST / "blog" / "index.html"] = blog_index(posts)
    for post in posts:
        written[DIST / "blog" / f'{post["slug"]}.html'] = post_page(post)
    for item in DATA["examples"] + [i for g in DATA["feature_groups"] for i in g["items"]]:
        where = item.get("path") or item.get("where")
        if where and not (ROOT / where).exists():
            sys.exit(f"site.json names a path that does not exist: {where}")
    for path, text in written.items():
        path.write_text(text)
    problems = check_links({p.resolve(): t for p, t in written.items()})
    if problems:
        sys.exit("broken links:\n  " + "\n  ".join(problems))
    print(f"built {len(written)} pages into {DIST.relative_to(ROOT)}/")


if __name__ == "__main__":
    main()
