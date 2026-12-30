"""What the demo prints, and the pauses for a presenter."""

import textwrap
from collections.abc import Sequence

WIDTH = 100


def _wrap(text: str, first: str, rest: str) -> str:
    return textwrap.fill(
        text,
        WIDTH,
        initial_indent=first,
        subsequent_indent=rest,
        break_long_words=False,
        break_on_hyphens=False,
    )


class Narrator:
    """Prints the acts. Without ``auto`` it waits for Enter before each act but the first."""

    def __init__(self, auto: bool) -> None:
        self.auto = auto
        self._started = False
        #: Everything printed so far.
        self.printed: list[str] = []

    def _print(self, text: str) -> None:
        self.printed.append(text)
        print(text, flush=True)

    def _pause(self) -> None:
        if self.auto:
            return
        try:
            input("\n  [Enter for the next act] ")
        except EOFError:
            # Nobody is there to press a key.
            self.auto = True

    def intro(self, lines: Sequence[str]) -> None:
        """Prints what the run is about."""
        for line in lines:
            self._print(_wrap(line, "", ""))

    def act(self, number: int, title: str, problem: str) -> None:
        """Opens an act with the problem it is about."""
        if self._started:
            self._pause()
        self._started = True
        self._print(f"\n{'=' * WIDTH}\nAct {number}: {title}\n")
        self._print(_wrap(problem, "  The problem: ", "    ") + "\n")

    def doing(self, text: str) -> None:
        """Prints a step."""
        self._print(_wrap(text, "  > ", "    "))

    def note(self, text: str) -> None:
        """Prints a measurement or a limit."""
        self._print(_wrap(text, "  - ", "    "))

    def lines(self, lines: Sequence[str]) -> None:
        """Prints lines as they are, indented."""
        for line in lines:
            self._print(f"    {line}")

    def check(self, result: str, claim: str, expected: str, seen: str, source: str) -> None:
        """Prints one check."""
        self._print(_wrap(claim, f"\n  {result}  ", "    "))
        for name, value in (("expected", expected), ("seen", seen), ("source", source)):
            self._print(_wrap(value, f"      {name + ':':<10}", " " * 16))

    def table(self, heading: str, rows: Sequence[tuple[str, str, str, str]]) -> None:
        """Prints the final table: act, result, claim, source."""
        self._print(f"\n{'=' * WIDTH}\n{heading}\n")
        for act, result, claim, source in rows:
            self._print(_wrap(f"{claim} [{source}]", f"  {act:>3}  {result:<14} ", " " * 22))
        self._print("")
