"""The project as a tree: its environment, its pipelines and its other files."""

from collections.abc import Mapping
from dataclasses import dataclass
from enum import Enum, auto
from pathlib import Path
from typing import Any

from PySide6.QtCore import Qt, Signal
from PySide6.QtGui import QColor, QIcon, QPainter
from PySide6.QtWidgets import QStyle, QTreeWidget, QTreeWidgetItem

from debussy.interface.gui.project import (
    environment_file,
    other_files,
    pipeline_files,
    pipeline_name,
    project_pipelines,
)

_PLACE = Qt.ItemDataRole.UserRole
#: The pixels of a picture, which Qt makes smaller.
_PICTURE = 64


class Kind(Enum):
    ENVIRONMENT = auto()
    PIPELINE = auto()
    FILE = auto()


@dataclass(frozen=True)
class Place:
    """What an item of the tree opens."""

    kind: Kind
    path: Path
    #: The pipeline that the file is of.
    pipeline: Path | None = None


_ICONS = {
    Kind.ENVIRONMENT: QStyle.StandardPixmap.SP_ComputerIcon,
    Kind.PIPELINE: QStyle.StandardPixmap.SP_MediaPlay,
    Kind.FILE: QStyle.StandardPixmap.SP_FileIcon,
}


def _painted(icon: QIcon) -> QIcon:
    """``icon``, which is black, in a color that a dark theme shows too."""
    picture = icon.pixmap(_PICTURE)
    painter = QPainter(picture)
    painter.setCompositionMode(QPainter.CompositionMode.CompositionMode_SourceIn)
    painter.fillRect(picture.rect(), QColor("#3d9a5f"))
    painter.end()
    return QIcon(picture)


class Sidebar(QTreeWidget):
    #: The ``Place`` that the user chose.
    opened = Signal(object)

    def __init__(self, titles: Mapping[str, str]) -> None:
        super().__init__()
        self._titles = titles
        self.setHeaderHidden(True)
        self.currentItemChanged.connect(self._chosen)

    def place(self) -> Place | None:
        item = self.currentItem()
        return item.data(0, _PLACE) if item else None

    def places(self) -> dict[Place, QTreeWidgetItem]:
        """Everything that the tree can open."""
        found = {}
        waiting: list[Any] = [self.invisibleRootItem()]
        while waiting:
            item = waiting.pop(0)
            place = item.data(0, _PLACE)
            if place is not None:
                found[place] = item
            waiting += (item.child(row) for row in range(item.childCount()))
        return found

    def show_project(self, project: Path) -> None:
        """Read the files of ``project`` again. Nothing is chosen after it."""
        self.blockSignals(True)
        self.clear()
        environment = environment_file(project)
        if environment is not None:
            place = Place(Kind.ENVIRONMENT, environment)
            self._add(self, f"Environment\n{environment.name}", place)
        pipelines = project_pipelines(project)
        if pipelines:
            folder = self._add(self, "Pipelines")
            for path, kind in pipelines.items():
                title = self._titles.get(kind, kind)
                text = f"{pipeline_name(path, project)}\n{title}"
                item = self._add(folder, text, Place(Kind.PIPELINE, path, path))
                for file in pipeline_files(path, pipelines):
                    name = file.relative_to(path.parent).as_posix()
                    self._add(item, name, Place(Kind.FILE, file, path))
            folder.setExpanded(True)
        others = other_files(project)
        if others:
            folder = self._add(self, "Other files")
            for file in others:
                name = file.relative_to(project).as_posix()
                self._add(folder, name, Place(Kind.FILE, file))
        self.blockSignals(False)

    def _add(
        self,
        parent: QTreeWidget | QTreeWidgetItem,
        text: str,
        place: Place | None = None,
    ) -> QTreeWidgetItem:
        item = QTreeWidgetItem(parent, [text])
        icon = QStyle.StandardPixmap.SP_DirIcon
        if place is None:
            item.setFlags(Qt.ItemFlag.ItemIsEnabled)
        else:
            item.setData(0, _PLACE, place)
            item.setToolTip(0, str(place.path))
            icon = _ICONS[place.kind]
        picture = self.style().standardIcon(icon)
        if icon is QStyle.StandardPixmap.SP_MediaPlay:
            picture = _painted(picture)
        item.setIcon(0, picture)
        return item

    def choose(self, place: Place) -> None:
        """Open ``place``, as a click does."""
        item = self.places()[place]
        if item is self.currentItem():
            self.opened.emit(place)
        else:
            self.setCurrentItem(item)
        item.setExpanded(True)

    def _chosen(self, item: QTreeWidgetItem | None, *_) -> None:
        place = item.data(0, _PLACE) if item else None
        if place is not None:
            self.opened.emit(place)
