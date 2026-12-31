"""The questions a command asks."""

from collections.abc import Callable

from debussy.cli.errors import CliError
from debussy.core.config.environment.scaffold import Question


class Questions:
    """Asks on the terminal, or takes the defaults with ``--no-input``."""

    def __init__(self, ask_input: Callable[[str], str], no_input: bool = False) -> None:
        self._ask_input = ask_input
        self.no_input = no_input

    def answer(self, text: str, default: str, choices: tuple[str, ...] = ()) -> str:
        """The answer to ``text``: ``default`` when it is empty or nothing is asked."""
        if self.no_input:
            return default
        shown = f" ({'/'.join(choices)})" if choices else ""
        suffix = f" [{default}]" if default else ""
        try:
            return self._ask_input(f"{text}{shown}{suffix}: ").strip() or default
        except EOFError:  # input ended: keep the defaults, and ask nothing else
            self.no_input = True
            return default

    def ask(self, question: Question, default: str) -> str:
        """The answer to a question about a new environment."""
        return self.answer(question.text, default, question.choices)

    def choose(
        self, text: str, default: str, choices: tuple[str, ...], shown: bool = True
    ) -> str:
        """One of ``choices``, asked again until it is one."""
        while True:
            answer = self.answer(text, default, choices if shown else ())
            if answer in choices:
                return answer
            if self.no_input:
                raise CliError(f"{answer!r} is not one of {', '.join(choices)}")
            text = f"{answer!r} is not one of {', '.join(choices)}. {text}"
            shown = False

    def require(self, text: str, option: str) -> str:
        """An answer that has no default, which ``option`` gives with ``--no-input``."""
        answer = self.answer(text, "")
        if not answer:
            raise CliError(f"{text}: give it with {option}")
        return answer
