# ADR-0057: A desktop app in Qt creates and runs pipelines

- **Status**: Accepted
- **Date**: 2026-12-31

**Context.** Creating a pipeline takes YAML and a terminal. Data people who use neither, and who know visual tools such as Pentaho or Airbyte, cannot start with Debussy. They need an app that they install and open, with no server to start and no Python to set up, on Windows, macOS and Linux. [ADR-0055](0055-interfaces-share-a-layer-of-use-cases.md) gives every interface the same use cases to call.

**Decision.** Debussy has a desktop app, written in Python with Qt through PySide6.

- **An interface like the others.** It is a package of `debussy.interface`, `gui`, beside `cli`. It calls `application` directly, with no server in between, and comes with an extra of its own, `debussy[gui]`, and the command `debussy-gui` ([ADR-0013](0013-install-only-what-you-use-extras-per-cloud-and-engine.md)).
- **The YAML files are the only source of truth.** The app reads and writes the files that the command line uses, and keeps the comments in them. It has no project format or database of its own, so a pipeline made in the app runs on Airflow or with `debussy run`, and the other way round.
- **A guided canvas.** The canvas shows each movement as its tables: source, raw, models, destination. The user fills forms, and the pipeline type decides how the boxes connect. There is no free wiring of steps, which the semantic model does not have ([ADR-0006](0006-a-semantic-model-composition-movement-phrase-motif.md)).
- **Each run is a process of its own**, because a process builds one pipeline at a time ([ADR-0031](0031-dependency-injection-through-a-process-wide-inject-container.md)). The window stays responsive, and the user can cancel the run.
- **The installers carry a Python of their own**, with Debussy installed in it as `pip` does. The app is not frozen in one executable, since Debussy finds its packages by name at run time ([ADR-0044](0044-packages-are-found-through-entry-points.md)).
- **Qt under the LGPL.** The app uses only the modules of Qt under the LGPL, ships the license text, and leaves the Qt libraries as files that a user can replace. Debussy stays under its own license. PyQt6, the other binding, is under the GPL.
- **Not a scheduler or a monitor.** The app creates, shows and runs pipelines on the user's machine. Schedules and production runs belong to the orchestrator ([ADR-0010](0010-a-local-orchestrator-and-a-cli-without-a-scheduler.md)). It shows no secret and writes none in a file ([ADR-0016](0016-secrets-never-in-files-credentials-staged-per-run.md)).

Alternatives:

- **A local web app** (FastAPI and React): a server to start, a port to protect, and a second language in the repository.
- **Tauri or Electron:** the same second language, and a Python process beside the app.
- **Tkinter:** comes with Python, but has no canvas with zoom and items, and looks dated.
- **Flet, Kivy, wxPython, GTK:** free and on the three systems, but each lacks a mature canvas, native controls or simple packaging on all of them.

**Consequences.** People who do not write YAML can build a pipeline, and a colleague can review it as text. The whole project stays in Python. The app needs tests without a screen on the three systems in CI, and each release gains installers to build, sign and keep updated. An installer takes more than 100 MB. The app is provisional in [docs/contract.md](../contract.md) until its installers are signed.

Debussy 2.0 has a prototype, marked as experimental: it creates every type of pipeline that `debussy new pipeline` writes, shows its flow and runs it, and has no installer. People who do not write YAML test it. If they cannot create and run an ingestion with it, this decision is reviewed before the rest of the app is written.

**References.** [ADR-0006](0006-a-semantic-model-composition-movement-phrase-motif.md), [ADR-0010](0010-a-local-orchestrator-and-a-cli-without-a-scheduler.md), [ADR-0055](0055-interfaces-share-a-layer-of-use-cases.md); [Qt for Python licenses](https://doc.qt.io/qtforpython-6/licenses.html).
