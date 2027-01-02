"""The desktop app, in Qt: ``debussy-gui``. It is an experiment in Debussy 2.0.

* ``forms``: what the app asks about each type of pipeline.
* ``jobs``: what runs in a process of its own, and how it talks to the window.
* ``flow``: a pipeline as the boxes and the arrows of its drawing.

These three do not import Qt. The other modules are the window and its parts.

The app calls ``debussy.application``, as every interface does, and the files of a project
are all that it keeps (ADR-0057).
"""

import sys


def entry_point() -> None:  # pragma: no cover - console script
    sys.exit(main(sys.argv))


def main(arguments: list[str]) -> int:
    """Open the app, on the project that the first argument names."""
    try:
        import PySide6.QtWidgets  # noqa: F401 - it says whether Qt is here
    except ImportError as error:
        print(
            f'debussy-gui: error: {error}: pip install "debussy[gui]"', file=sys.stderr
        )
        return 2
    from debussy.interface.gui.app import start

    return start(arguments)
