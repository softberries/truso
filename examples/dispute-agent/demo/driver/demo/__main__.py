"""``python -m demo``: what ``demo.sh`` runs.

The acts are not written yet: this starts the stack, says so and stops it.
"""

import argparse

from demo.stack import BACKENDS, Stack


def arguments() -> argparse.Namespace:
    """The options ``demo.sh`` passes on."""
    parser = argparse.ArgumentParser(prog="demo")
    parser.add_argument("--backend", required=True, choices=BACKENDS)
    parser.add_argument("--auto", action="store_true", help="run through without pauses")
    parser.add_argument("--llm", default="scripted", choices=("scripted", "anthropic", "openai"))
    parser.add_argument("--big", action="store_true", help="more disputes")
    parser.add_argument("--keep", action="store_true", help="leave the stack running")
    return parser.parse_args()


def main() -> None:
    args = arguments()
    stack = Stack(args.backend)
    stack.up()
    print(f"the stack is up on {args.backend} with the {args.llm} LLM; no acts are written yet")
    if not args.keep:
        stack.down()


if __name__ == "__main__":
    main()
