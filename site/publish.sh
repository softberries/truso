#!/usr/bin/env bash
# Builds the site and pushes it to the gh-pages branch, which GitHub Pages serves at
# https://softberries.github.io/truso/. Does nothing if the built site is what gh-pages already holds.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"

python3 site/build.py
touch site/dist/.nojekyll

git fetch -q origin gh-pages
parent=$(git rev-parse refs/remotes/origin/gh-pages)

index=$(mktemp)
trap 'rm -f "$index"' EXIT
rm -f "$index"
# -f: site/dist holds a docs/ directory, which a local exclude rule may name.
tree=$(GIT_INDEX_FILE="$index" git --work-tree=site/dist add -A -f . && GIT_INDEX_FILE="$index" git write-tree)

if [ "$tree" = "$(git rev-parse "$parent^{tree}")" ]; then
  echo "gh-pages already holds this build"
  exit 0
fi

commit=$(git commit-tree "$tree" -p "$parent" -m "Website built from $(git rev-parse --short HEAD) [skip ci]")
git push origin "$commit:refs/heads/gh-pages"
echo "pushed $commit; GitHub deploys it within a minute or two"
