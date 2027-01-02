"""The connections that the user saved on this machine (ADR-0058).

What is harmless is in ``connections.json``, in the configuration folder of the user. The
password, and each setting that Debussy does not know to be harmless, are in the vault of
the system, through ``keyring`` (the extra ``vault``). The names are the ones of
``debussy.connections.saved_name``.
"""

import json
import os
import sys
from pathlib import Path
from typing import Any

from debussy.core.local import WINDOWS

CONFIG_HOME_VARIABLE = "DEBUSSY__CONFIG_HOME"
#: The settings that the file may have. Any other one goes to the vault.
HARMLESS = ("type", "host", "port", "user", "database", "path")
#: What the vault calls the program that keeps the passwords.
SERVICE = "debussy"
#: keyring gives less to what is not the vault of a system, such as a file.
_LEAST_PRIORITY = 1


class VaultError(ValueError):
    """The vault of the system is missing, or did not do what was asked."""


def config_home() -> Path:
    """``$DEBUSSY__CONFIG_HOME``, else the folder of the system for settings."""
    given = os.environ.get(CONFIG_HOME_VARIABLE)
    if given:
        return Path(given).expanduser()
    if WINDOWS:
        base = os.environ.get("APPDATA") or Path.home() / "AppData" / "Roaming"
    elif sys.platform == "darwin":
        base = Path.home() / "Library" / "Application Support"
    else:
        base = os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config"
    return Path(base) / "debussy"


def connections_file() -> Path:
    """The file with what is harmless of each connection."""
    return config_home() / "connections.json"


def _read() -> dict[str, dict]:
    path = connections_file()
    try:
        found = json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return {}
    except ValueError:
        found = None
    if not isinstance(found, dict):
        raise ValueError(f"{path} is not a JSON object: correct it, or delete it")
    return found


def _write(connections: dict[str, dict]) -> None:
    path = connections_file()
    path.parent.mkdir(parents=True, exist_ok=True)
    new = path.with_name(f"{path.name}.new")
    new.write_text(
        json.dumps(connections, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    new.replace(path)


def _vault() -> Any:
    """The vault of the system."""
    try:
        import keyring
    except ImportError:
        raise VaultError(
            'The vault of the system needs keyring: pip install "debussy[vault]"'
        ) from None
    try:
        vault = keyring.get_keyring()
        usable = vault.priority >= _LEAST_PRIORITY
    except Exception:  # each system has its own errors
        usable = False
    if not usable:
        raise VaultError("This machine has no vault for passwords")
    return vault


def no_vault() -> str:
    """Why a connection cannot be saved here, or an empty text when it can."""
    try:
        _vault()
    except VaultError as error:
        return str(error)
    return ""


def harmless(settings: dict) -> dict:
    """The part of ``settings`` that may be in a file, and shown."""
    return {key: value for key, value in settings.items() if key in HARMLESS}


def saved() -> dict[str, dict]:
    """Each saved connection -> its settings that are harmless."""
    return {name: dict(entry["settings"]) for name, entry in _read().items()}


def secrets(name: str) -> dict:
    """The settings of the connection ``name`` that are in the vault."""
    if not _read().get(name, {}).get("vault"):
        return {}
    try:
        found = _vault().get_password(SERVICE, name)
    except VaultError:
        raise
    except Exception as error:  # refused by the user, or locked
        raise VaultError(
            f"The vault did not give the password of {name}: {error}"
        ) from None
    if found is None:
        raise VaultError(
            f"The vault has no password of {name}: save the connection again"
        )
    return json.loads(found)


def load(name: str) -> dict | None:
    """Every setting of the connection ``name``, or ``None`` when it is not saved."""
    found = saved().get(name)
    return None if found is None else {**found, **secrets(name)}


def save(name: str, settings: dict) -> None:
    """Save a connection, in the place of the one that has the name."""
    connections = _read()
    shown = harmless(settings)
    hidden = {key: value for key, value in settings.items() if key not in shown}
    vault = _vault()
    if hidden:
        try:
            vault.set_password(SERVICE, name, json.dumps(hidden))
        except Exception as error:  # refused by the user, locked, or too long
            raise VaultError(
                f"The vault did not keep the password of {name}: {error}"
            ) from None
    elif connections.get(name, {}).get("vault"):
        _forget(name)
    _write({**connections, name: {"settings": shown, "vault": bool(hidden)}})


def _forget(name: str) -> None:
    try:
        vault = _vault()
        if vault.get_password(SERVICE, name) is not None:
            vault.delete_password(SERVICE, name)
    except VaultError:
        raise
    except Exception as error:  # refused by the user, or locked
        raise VaultError(
            f"The vault did not remove the password of {name}: {error}"
        ) from None


def remove(name: str) -> None:
    """Remove a saved connection, from the vault and from the file."""
    connections = _read()
    if connections.pop(name)["vault"]:
        _forget(name)
    _write(connections)
