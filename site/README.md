# site

The Truso website: a static site, built by one script with no dependencies.

```sh
python3 site/build.py                                   # writes site/dist/
python3 -m http.server 8765 --bind 127.0.0.1 --directory site/dist
```

The build needs Python 3.12 or later. It fails if a link between pages points at a page or a heading that does not
exist, or if `data/site.json` names a path that is not in the repository. `site/dist/` is not tracked.

The site is served by GitHub Pages at <https://softberries.github.io/truso/> from the `gh-pages` branch, which holds
only the built pages. `site/publish.sh` builds the site and pushes it there; it does nothing if nothing changed.

| Path | What it holds |
|---|---|
| `content/` | The pages, in Markdown. The front matter has `title`, `description` and `order` |
| `build.py` | The generator: a small Markdown renderer, the page layout, and the landing, features, examples and benchmarks pages |
| `data/site.json` | The features, the examples and the benchmark figures those pages show. The figures are copied from `benches/results/2026-12-31-m3max.md`; no script compares them |
| `theme/` | The stylesheet (light and dark), the script (theme switch, copy buttons, the journal replay) and the mark |
| `tests/quickstart.sh` | Runs every command of `quickstart.md` and `first-agent.md` and checks the results |
| `tests/check-commands.sh` | Checks that the pages show the commands of that script, all of them and no others, and the code of the repository |

After a change to a page, to the script or to `examples/starter`, run:

```sh
site/tests/check-commands.sh
site/tests/quickstart.sh kafka
site/tests/quickstart.sh postgres
```

`quickstart.sh` needs Docker and the other prerequisites of the quickstart. It starts the development storage of
`deploy/docker-compose.yml` and leaves it running; `--down` removes it at the end, with its data. It stops before it
starts anything if another program or container has one of its ports.

`--show` prints the output of each block of commands. The ```` ```text ```` blocks of the pages are copied from such a
run. No script compares them, so copy them again when an output changes, and update the footer of `quickstart.md`.
