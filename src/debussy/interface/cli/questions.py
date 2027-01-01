"""The questions a command asks."""

from collections.abc import Callable
from typing import TextIO

from debussy.application.new.dialog import UnsetConnection
from debussy.core.config.environment.scaffold import Question
from debussy.interface.cli.errors import CliError, option, set_command, warn


class Questions:
    """Asks on the terminal, or takes the defaults with ``--no-input``.

    It is the ``Dialog`` of the use cases that write a project or a pipeline.
    """

    def __init__(
        self,
        ask_input: Callable[[str], str],
        no_input: bool = False,
        out: TextIO | None = None,
    ) -> None:
        self._ask_input = ask_input
        self._out = out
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

    def several(self, text: str, names: list[str]) -> list[str]:
        """The ones of ``names`` chosen from a list, asked again until they are in it."""
        if self.no_input:
            return names
        by_answer = {str(number): name for number, name in enumerate(names, start=1)}
        for number, name in by_answer.items():
            self.tell(f"  {number}. {name}")
        by_answer.update({name: name for name in names})
        while True:
            answer = self.answer(
                f"{text} (names or numbers, separated by commas)", "all"
            )
            if answer == "all":
                return names
            words = [word.strip() for word in answer.split(",") if word.strip()]
            unknown = [word for word in words if word not in by_answer]
            if words and not unknown:
                return list(dict.fromkeys(by_answer[word] for word in words))
            self.tell(f"Not in the list: {', '.join(unknown)}")

    def require(self, text: str, *fields: str) -> str:
        """An answer that has no default, which an option gives with ``--no-input``."""
        answer = self.answer(text, "")
        if not answer:
            *others, last = [option(field) for field in fields]
            shown = f"{', '.join(others)} or {last}" if others else last
            raise CliError(f"{text}: give it with {shown}")
        return answer

    def tell(self, text: str) -> None:
        print(text, file=self._out)

    def warn(self, text: str) -> None:
        warn(text)

    def connection_not_set(self, unset: UnsetConnection) -> None:
        self.tell(
            f"The connection {unset.connection} is not set. Before a local run:\n"
            f"{set_command(unset)}"
        )
