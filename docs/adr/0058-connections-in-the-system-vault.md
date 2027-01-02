# ADR-0058: Connections of a user live in the vault of the system

- **Status**: Accepted
- **Date**: 2027-01-02

**Context.** Outside an orchestrator, a connection is an environment variable with a JSON object, password included ([ADR-0016](0016-secrets-never-in-files-credentials-staged-per-run.md)). Who works in a terminal exports it in each session, or keeps it in a shell profile, which is a file with a password. The desktop app keeps its connections in memory and asks for them again each time it opens ([ADR-0057](0057-a-desktop-app-in-qt.md)). A run that starts with nobody there, such as a scheduled one, has no one to ask.

**Decision.** A user can save a connection on the machine, and every interface finds it by its id.

- **The password goes to the vault of the system**, through [`keyring`](https://github.com/jaraco/keyring): Keychain on macOS, Credential Locker on Windows, and Secret Service or KWallet on Linux. So do the other settings that Debussy cannot tell to be harmless: the ones it does not know, and a `url`.
- **The rest goes to a file of the user**: the id, type, host, port, user, database and path. It is in the configuration folder of the user, never in the project, and it names no secret.
- **The environment variable wins.** `DEBUSSY__CONNECTION__<ID>` is read first, then the saved connection. CI, containers and Airflow do not change, and secret URIs work as before.
- **One set of use cases** ([ADR-0055](0055-interfaces-share-a-layer-of-use-cases.md)): `debussy connection add`, `list`, `test` and `remove`, and the connections of the app. `add` asks for the password without showing it, and does not take it as an argument, which the history of the shell would keep. `list` never shows a secret.
- **Without a vault, nothing is saved.** On a server with none, the command says so and names the variable to set. There is no fallback to a file, encrypted or not.
- **An extra**, `debussy[vault]`, which `debussy[gui]` includes ([ADR-0013](0013-install-only-what-you-use-extras-per-cloud-and-engine.md)).

This record adds to ADR-0016, and changes nothing in it: a secret is still never in a file.

Alternatives:

- **A file encrypted with a password of its own:** works the same everywhere, but a scheduled run cannot type that password, and Debussy would maintain cryptography.
- **A file that only the user can read:** simple, and it is still a password in a file, which backups copy.
- **The secret manager of a cloud:** already supported by a secret URI. It needs a cloud, which a first project does not have.

**Consequences.** A connection is set once, and works in the app, in the terminal and in a scheduled run. The vault protects the password from other users and from who copies the disk, not from other programs of the same user: on macOS, any script that the same Python runs can read it without a question. Another Python, such as a new virtual environment, may make macOS ask for permission. A connection is of the machine, so a colleague who gets the project sets their own.

**References.** [ADR-0013](0013-install-only-what-you-use-extras-per-cloud-and-engine.md), [ADR-0016](0016-secrets-never-in-files-credentials-staged-per-run.md), [ADR-0055](0055-interfaces-share-a-layer-of-use-cases.md), [ADR-0057](0057-a-desktop-app-in-qt.md); [security notes of keyring](https://github.com/jaraco/keyring#security-considerations).
