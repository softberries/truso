# site

The content of the Truso website. The website itself, which will render these pages, does not exist yet.

| Path | What it holds |
|---|---|
| `content/` | The pages, in Markdown. The front matter has `title`, `description` and `order` |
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
