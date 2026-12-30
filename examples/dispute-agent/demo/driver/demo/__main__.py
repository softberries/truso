"""``python -m demo``: what ``demo.sh`` runs. Its exit code says whether every check held."""

import argparse
import sys

from demo.checks import EvidenceError, time_factor
from demo.narrate import Narrator
from demo.run import chosen, mixed, run_acts
from demo.stack import BACKENDS, Stack

INTRO = (
    "An agent handles card chargebacks: it gathers evidence, has a model assess it, asks the "
    "merchant about large amounts, and files the response with the card network. Three nodes run "
    "it. Each act names a problem, breaks something, and checks the result. Every check names its "
    "evidence: where there is one, a witness outside Truso; else Truso's own records, or the app's "
    "own account."
)


def arguments() -> argparse.Namespace:
    """The options ``demo.sh`` passes on."""
    parser = argparse.ArgumentParser(prog="demo")
    parser.add_argument("--backend", required=True, choices=BACKENDS)
    parser.add_argument("--auto", action="store_true", help="run through without pauses")
    parser.add_argument("--llm", default="scripted", choices=("scripted", "anthropic", "openai"))
    parser.add_argument("--big", action="store_true", help="more disputes")
    parser.add_argument("--keep", action="store_true", help="leave the stack running")
    return parser.parse_args()


def main() -> int:
    args = arguments()
    # A bad value is refused before anything is started.
    time_factor()
    chosen()
    mixed(args.llm)
    narrator = Narrator(args.auto)
    narrator.intro([INTRO, f"Backend: {args.backend}. LLM: {args.llm}."])
    stack = Stack(args.backend)
    try:
        stack.up()
    except EvidenceError as error:
        print(f"the stack did not start: {error}", file=sys.stderr)
        return 1
    report = run_acts(stack, args.llm, args.big, narrator)
    if not args.keep:
        stack.down()
    return report.exit_code()


if __name__ == "__main__":
    sys.exit(main())
