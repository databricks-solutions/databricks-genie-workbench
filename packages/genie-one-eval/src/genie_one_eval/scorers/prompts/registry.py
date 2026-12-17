"""The Prompt Registry (mlflow_conventions 1.9 ``prompts.registry``).

Every prompt a model call sends is a ``GraderPrompt`` pin in the package: its id, version and text, whose SHA-256 a
unit test pins. The pin is the one source of a prompt's text (mlflow_conventions 1.55 ``prompts.registry``).
When the registry is on, ``PromptRegistry.resolve(pin)`` finds the one registry version tagged with the pin's version
and hash, registers the pin when no version carries its version tag, then loads that version by number (never by
alias) and checks its template hashes to the pin. The loaded text is what the caller sends, with status
``registered``. When the registry is off, resolve returns the pin's own text with status ``off``: nothing is
registered or loaded, and every model call sends the same text the registry would have held.

Errors are ``PromptRegistryError`` with a code only, never a host, a name or MLflow's text. ``prompt_registry_unavailable``
(the schema's ``CREATE FUNCTION``, ``EXECUTE`` and ``MANAGE`` grants, or the service) and
``prompt_registry_feature_disabled`` (the registry refuses with FEATURE_DISABLED: the workspace's Prompt Registry
preview is off, read from the error's code only) are not raised: they are status ``off``. Only
``prompt_mismatch`` (the registry's text for a pin isn't the package's) is raised, and nothing is sent.

This is the only module that calls the registry (the allowlist row, and the guard kit's prompt registry rule).
"""

from __future__ import annotations

import hashlib
import threading
from dataclasses import dataclass, field
from typing import Iterable, Protocol

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.scorers.prompts import GraderPrompt

PROMPT_REGISTRY_UNAVAILABLE = conventions.PROMPT_REGISTRY_UNAVAILABLE
PROMPT_REGISTRY_FEATURE_DISABLED = conventions.PROMPT_REGISTRY_FEATURE_DISABLED
PROMPT_MISMATCH = conventions.PROMPT_MISMATCH
_NOT_FOUND = frozenset({"RESOURCE_DOES_NOT_EXIST", "NOT_FOUND"})
_FEATURE_DISABLED = "FEATURE_DISABLED"  # the registry's error code when the workspace's Prompt Registry preview is off
_PAGE = 50


class PromptRegistryError(Exception):
    """``args[0]`` is one of ``conventions.PROMPT_ERRORS``; nothing else is kept."""

    @property
    def code(self) -> str:
        return self.args[0]


@dataclass(frozen=True)
class Stored:
    """One registry version as read: its number, template and tags."""

    version: int
    template: str
    tags: dict[str, str]


@dataclass(frozen=True)
class Registered:
    """A pin as its text is sent: the registry's version of it (status ``registered``, where it was read), or the
    pin's own text with no version (status ``off``, the reason its code). The text is the same either way."""

    pin: GraderPrompt
    name: str
    version: int | None
    text: str
    status: str = conventions.PROMPT_REGISTRY_REGISTERED
    reason: str | None = None  # the refusal's code, when off

    @property
    def uri(self) -> str | None:
        """The registry version a judge read (``g1e.prompt_uri``); None when the registry is off."""
        if self.status != conventions.PROMPT_REGISTRY_REGISTERED:
            return None
        return f"prompts:/{self.name}/{self.version}"


class Backend(Protocol):
    def versions(self, name: str) -> list[Stored]: ...  # every version; [] when the prompt doesn't exist

    def add(self, name: str, template: str, tags: dict[str, str]) -> int: ...  # the new version's number

    def load(self, name: str, version: int) -> Stored: ...


def _sha256(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _tags(pin: GraderPrompt) -> dict[str, str]:
    return {conventions.PROMPT_VERSION_TAG: str(pin.version), conventions.PROMPT_SHA256_TAG: pin.sha256}


class PromptRegistry:
    """The engine schema's prompts. One per process is enough: a resolved pin is cached, since a registry version
    never changes once written. Safe to share across threads (evaluate's scorer workers)."""

    def __init__(self, catalog: str, schema: str, backend: Backend | None = None):
        if not catalog or not schema:
            raise ValueError("catalog and schema: required to name the prompts")
        self.catalog = catalog
        self.schema = schema
        self.backend = backend if backend is not None else MlflowRegistry()
        self._resolved: dict[str, Registered] = {}
        self._locks: dict[str, threading.Lock] = {}
        self._lock = threading.Lock()

    def name(self, pin: GraderPrompt) -> str:
        return conventions.prompt_name(self.catalog, self.schema, pin.id)

    def resolve(self, pin: GraderPrompt) -> Registered:
        with self._lock:
            pin_lock = self._locks.setdefault(pin.ref, threading.Lock())
        with pin_lock:  # one pin's registry calls never queue another pin's
            found = self._resolved.get(pin.ref)
            if found is None:
                found = self._resolved[pin.ref] = self._resolve(pin)
            return found

    def text(self, pin: GraderPrompt) -> str:
        return self.resolve(pin).text

    def sync(self, pins: Iterable[GraderPrompt]) -> dict[str, Registered]:
        """Every pin resolved (registered where missing), by ref; raises the first pin's error."""
        return {pin.ref: self.resolve(pin) for pin in pins}

    def _same_version(self, name: str, pin: GraderPrompt) -> list[Stored]:
        """Every registry version tagged with the pin's version; ``prompt_mismatch`` when one has other text."""
        try:
            same_version = [v for v in self.backend.versions(name)
                            if v.tags.get(conventions.PROMPT_VERSION_TAG) == str(pin.version)]
        except Exception as exc:  # noqa: BLE001 -- any read failure: its code only, no text kept
            raise PromptRegistryError(_refusal_code(exc)) from None
        if any(v.tags.get(conventions.PROMPT_SHA256_TAG) != pin.sha256 for v in same_version):
            raise PromptRegistryError(PROMPT_MISMATCH)  # this version was registered with other text
        return same_version

    def _resolve(self, pin: GraderPrompt) -> Registered:
        name = self.name(pin)
        try:
            return self._registered(pin, name)
        except PromptRegistryError as exc:
            if exc.code == PROMPT_MISMATCH:
                raise  # the registry holds other text for this pin: a real error, nothing is sent
            # PR-1 (mlflow_conventions 1.55 prompts.registry): the registry is off, so the pin's own text is the text
            return Registered(pin=pin, name=name, version=None, text=pin.text, status=conventions.PROMPT_REGISTRY_OFF,
                              reason=exc.code)

    def _registered(self, pin: GraderPrompt, name: str) -> Registered:
        """The pin as the registry holds it: registered once where missing, loaded by number, hash checked."""
        same_version = self._same_version(name, pin)
        try:
            if not same_version:
                added = self.backend.add(name, pin.text, _tags(pin))
                # Two jobs syncing at once can both register: identical versions, and every run takes the lowest.
                same_version = [*self._same_version(name, pin), Stored(added, pin.text, _tags(pin))]
            number = min(v.version for v in same_version)
            stored = self.backend.load(name, number)
        except PromptRegistryError:
            raise
        except Exception as exc:  # noqa: BLE001
            raise PromptRegistryError(_refusal_code(exc)) from None
        if _sha256(stored.template) != pin.sha256 or stored.tags.get(conventions.PROMPT_SHA256_TAG) != pin.sha256:
            raise PromptRegistryError(PROMPT_MISMATCH)
        return Registered(pin=pin, name=name, version=number, text=stored.template)


def pins_record(registered: Iterable[Registered]) -> dict:
    """What a run records of its prompts (``config_json.prompts``, uc 1.67; mlflow_conventions prompts.recorded): each
    pin's ref, SHA-256 and the registry status its text was sent under, by prompt id; ``reason`` names the code when
    the registry is off. Holds no text."""
    out = {}
    for item in registered:
        entry = {"ref": item.pin.ref, "sha256": item.pin.sha256, "registry": item.status}
        if item.reason is not None:
            entry["reason"] = item.reason
        out[item.pin.id] = entry
    return dict(sorted(out.items()))


def _refusal_code(exc: BaseException) -> str:
    """The code a failed registry call maps to. FEATURE_DISABLED (the workspace's Prompt Registry preview is off)
    keeps its own code; any other failure is unavailable. Only the error's ``error_code`` is read, never its message."""
    try:
        code = exc.error_code
    except Exception:  # noqa: BLE001 -- no code: unavailable
        return PROMPT_REGISTRY_UNAVAILABLE
    return PROMPT_REGISTRY_FEATURE_DISABLED if type(code) is str and code == _FEATURE_DISABLED else PROMPT_REGISTRY_UNAVAILABLE


def _not_found(exc: BaseException) -> bool:
    """A prompt that doesn't exist yet: an error whose ``error_code`` is a not-found code. Anything else is a failed
    read, never an absent prompt."""
    try:
        code = exc.error_code
    except Exception:  # noqa: BLE001 -- no code: not a recognized not-found
        return False
    return type(code) is str and code in _NOT_FOUND


class MlflowRegistry:
    """The registry through MLflow 3.11.1, in Unity Catalog (the default registry under Databricks tracking)."""

    def versions(self, name: str) -> list[Stored]:
        return self._tagged_versions(name)

    def _tagged_versions(self, name: str) -> list[Stored]:
        import mlflow

        client = mlflow.MlflowClient()
        out: list[Stored] = []
        token = None
        while True:
            try:
                page = client.search_prompt_versions(name, max_results=_PAGE, page_token=token)
            except Exception as exc:
                if _not_found(exc):
                    return []
                raise
            out += [Stored(int(v.version), v.template, dict(v.tags or {})) for v in page]
            token = page.token
            if not token:
                return out

    def add(self, name: str, template: str, tags: dict[str, str]) -> int:
        import mlflow

        return int(mlflow.genai.register_prompt(name=name, template=template, tags=tags,
                                                commit_message="genie-one-eval package pin").version)

    def load(self, name: str, version: int) -> Stored:
        import mlflow

        v = mlflow.genai.load_prompt(name, version=version, link_to_model=False)
        return Stored(int(v.version), v.template, dict(v.tags or {}))


@dataclass
class FakeRegistry:
    """A registry for tests: prompts by name, each a list of versions. ``fail`` makes every call raise; ``calls``
    records (method, name). Never calls MLflow."""

    prompts: dict[str, list[Stored]] = field(default_factory=dict)
    fail: bool = False
    calls: list[tuple[str, str]] = field(default_factory=list)

    def _check(self, method: str, name: str) -> None:
        self.calls.append((method, name))
        if self.fail:
            raise OSError("registry unreachable")

    def versions(self, name: str) -> list[Stored]:
        self._check("versions", name)
        return list(self.prompts.get(name, []))

    def add(self, name: str, template: str, tags: dict[str, str]) -> int:
        self._check("add", name)
        versions = self.prompts.setdefault(name, [])
        versions.append(Stored(len(versions) + 1, template, dict(tags)))
        return len(versions)

    def load(self, name: str, version: int) -> Stored:
        self._check("load", name)
        return next(v for v in self.prompts[name] if v.version == version)


def fake_registry(**kwargs) -> PromptRegistry:
    """A ``PromptRegistry`` over a ``FakeRegistry``, for tests (``.backend`` is the fake)."""
    return PromptRegistry("cat", "sch", backend=FakeRegistry(**kwargs))
