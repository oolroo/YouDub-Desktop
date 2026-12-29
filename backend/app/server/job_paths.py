"""Path and root safety for the dedicated headless job service.

Headless jobs receive absolute local paths from an upstream process. Nothing in
this module creates implicit disk authorization: roots are explicit, must be
pairwise disjoint and non-nested, and every request path is checked lexically
and against symlink/junction redirection before it is used.
"""

from __future__ import annotations

import os
import shutil
from dataclasses import dataclass
from pathlib import Path

_WINDOWS = os.name == "nt"
_SEP = "\\" if _WINDOWS else "/"
_BAD_WINDOWS_CHARS = set('<>:"|?*')
_RESERVED_WINDOWS_NAMES = {
    "con", "prn", "aux", "nul",
    *(f"com{i}" for i in range(1, 10)),
    *(f"lpt{i}" for i in range(1, 10)),
}


class RootConfigError(ValueError):
    """Raised when explicit headless roots are missing, overlapping or redirected."""


class PathNotAllowedError(PermissionError):
    code = "PATH_NOT_ALLOWED"


class InvalidInputError(ValueError):
    code = "INVALID_INPUT"


class InvalidTargetError(ValueError):
    code = "INVALID_TARGET"


class TargetExistsError(FileExistsError):
    code = "TARGET_EXISTS"


@dataclass(frozen=True)
class JobRoots:
    input_root: Path
    output_root: Path
    data_dir: Path
    config_dir: Path

    @property
    def input_key(self) -> str:
        return path_key(self.input_root)

    @property
    def output_key(self) -> str:
        return path_key(self.output_root)

    @property
    def data_key(self) -> str:
        return path_key(self.data_dir)

    @property
    def config_key(self) -> str:
        return path_key(self.config_dir)


def path_key(path: Path | str) -> str:
    """Case-folded (on Windows) canonical comparison key for a directory path."""
    return os.path.normcase(os.path.normpath(str(path)))


def _contains(root_key: str, child_key: str) -> bool:
    root = root_key.rstrip("\\/")
    child = child_key.rstrip("\\/")
    return child == root or child.startswith(root + _SEP)


def _validate_component(component: str, *, error_cls: type[Exception]) -> None:
    if not component or component in {".", ".."}:
        raise error_cls("Path contains an unsafe component.")
    if any(ord(ch) < 32 for ch in component):
        raise error_cls("Path contains a control character.")
    if _WINDOWS:
        if component.endswith(" ") or component.endswith("."):
            raise error_cls("Windows path components must not end with a space or dot.")
        if any(ch in _BAD_WINDOWS_CHARS for ch in component):
            raise error_cls("Path contains a character that is unsafe on Windows.")
        base = component.split(".", 1)[0].lower()
        if base in _RESERVED_WINDOWS_NAMES:
            raise error_cls("Path uses a reserved Windows device name.")


def _normalize_local_path(raw: object, *, error_cls: type[Exception]) -> Path:
    """Validate a local absolute path without following links or touching disk."""
    if not isinstance(raw, (str, Path)):
        raise error_cls("Path must be a string.")
    text = str(raw)
    if not text or not text.strip():
        raise error_cls("Path must not be empty.")
    if text != text.strip():
        raise error_cls("Path must not have leading or trailing whitespace.")
    if "\x00" in text:
        raise error_cls("Path contains a NUL byte.")

    if _WINDOWS:
        if text.startswith("\\\\") or text.startswith("//") or text.startswith("\\") or text.startswith("/"):
            # Covers UNC, \\?\, \\.\ and root-relative paths without a drive.
            raise error_cls("Only local absolute drive paths are allowed.")
        pure = Path(text)
        drive = pure.drive
        if len(drive) != 2 or drive[1] != ":" or not drive[0].isalpha():
            raise error_cls("Only local absolute drive paths are allowed.")
        if not pure.is_absolute():
            raise error_cls("Path must be absolute.")
        remainder = text[2:].replace("/", "\\")
        raw_parts = [part for part in remainder.split("\\") if part]
        if not raw_parts:
            raise error_cls("A drive root cannot be used as a job path or root.")
        for part in raw_parts:
            if part == "..":
                raise error_cls("Path traversal is not allowed.")
            if part == ".":
                continue
            _validate_component(part, error_cls=error_cls)
        return Path(f"{drive.upper()}{_SEP}" + _SEP.join(raw_parts))

    # POSIX
    if text.startswith("//"):
        raise error_cls("UNC-style paths are not allowed.")
    if not text.startswith("/"):
        raise error_cls("Path must be absolute.")
    raw_parts = [part for part in text.split("/") if part]
    for part in raw_parts:
        if part == "..":
            raise error_cls("Path traversal is not allowed.")
        if part == ".":
            continue
        if any(ord(ch) < 32 for ch in part):
            raise error_cls("Path contains a control character.")
    return Path("/" + "/".join(part for part in raw_parts if part != "."))


def _is_link(path: Path) -> bool:
    try:
        if path.is_symlink():
            return True
        is_junction = getattr(path, "is_junction", None)
        return bool(is_junction()) if callable(is_junction) else False
    except OSError as exc:
        raise PathNotAllowedError("Path could not be inspected safely.") from exc


def assert_no_links(path: Path) -> None:
    """Reject symlinks and Windows junctions in the path itself or any existing ancestor."""
    parts = path.parts
    if not parts:
        raise PathNotAllowedError("Invalid path.")
    current = Path(parts[0])
    for part in parts[1:]:
        current = current / part
        if _is_link(current):
            raise PathNotAllowedError("Symlinks and junctions are not allowed in job paths.")


def _check_existing_ancestors(path: Path, *, error_cls: type[Exception]) -> None:
    """Existing ancestors must be real directories; missing ones may be created later."""
    for ancestor in [*reversed(path.parents), path]:
        if ancestor == Path(ancestor.anchor):
            continue
        try:
            exists = ancestor.exists() or ancestor.is_symlink()
        except OSError as exc:
            raise error_cls("Path ancestors could not be inspected safely.") from exc
        if not exists:
            continue
        if _is_link(ancestor):
            raise error_cls("Symlinks and junctions are not allowed in configured roots.")
        if not ancestor.is_dir():
            raise error_cls("An existing ancestor of this path is not a directory.")


def validate_roots(
    *,
    input_root: object,
    output_root: object,
    data_dir: object,
    config_dir: object,
) -> JobRoots:
    """Validate explicit, disjoint roots; raise RootConfigError on any misconfiguration."""
    values = {
        "input_root": input_root,
        "output_root": output_root,
        "data_dir": data_dir,
        "config_dir": config_dir,
    }
    normalized: dict[str, Path] = {}
    for name, raw in values.items():
        if raw is None:
            raise RootConfigError(f"{name} is required in headless mode.")
        try:
            path = _normalize_local_path(raw, error_cls=RootConfigError)
            assert_no_links(path)
            _check_existing_ancestors(path, error_cls=RootConfigError)
        except RootConfigError:
            raise
        except PathNotAllowedError as exc:
            raise RootConfigError(f"{name} is not a safe local path: {exc}") from exc
        normalized[name] = path

    input_path = normalized["input_root"]
    output_path = normalized["output_root"]
    data_path = normalized["data_dir"]
    config_path = normalized["config_dir"]

    if not input_path.exists() or not input_path.is_dir():
        raise RootConfigError("input_root must be an existing directory.")
    for name, path in (("output_root", output_path), ("data_dir", data_path), ("config_dir", config_path)):
        if path.exists() and not path.is_dir():
            raise RootConfigError(f"{name} must be a directory (or not exist yet).")

    keys = {
        "input_root": path_key(input_path),
        "output_root": path_key(output_path),
        "data_dir": path_key(data_path),
    }
    names = list(keys)
    for i, left in enumerate(names):
        for right in names[i + 1:]:
            if _contains(keys[left], keys[right]) or _contains(keys[right], keys[left]):
                raise RootConfigError(
                    f"{left} and {right} must be distinct and must not be nested."
                )

    config_key = path_key(config_path)
    if _contains(keys["input_root"], config_key) or _contains(keys["output_root"], config_key):
        raise RootConfigError("config_dir must not be located inside the input or output tree.")

    return JobRoots(
        input_root=input_path,
        output_root=output_path,
        data_dir=data_path,
        config_dir=config_path,
    )


def resolve_input_path(roots: JobRoots, raw_path: object) -> Path:
    """Resolve an upstream input file inside input_root, rejecting unsafe paths."""
    try:
        path = _normalize_local_path(raw_path, error_cls=PathNotAllowedError)
        assert_no_links(path)
    except PathNotAllowedError:
        raise
    except RootConfigError as exc:  # pragma: no cover - error_cls is PathNotAllowedError
        raise PathNotAllowedError(str(exc)) from exc
    key = path_key(path)
    root_key = roots.input_key
    if key == root_key or not _contains(root_key, key):
        raise PathNotAllowedError("input_path must be inside the configured input_root.")
    try:
        if not path.exists() or not path.is_file():
            raise InvalidInputError("Input file does not exist or is not a regular file.")
    except OSError as exc:
        raise InvalidInputError("Input file does not exist or is not readable.") from exc
    if _is_link(path):
        raise PathNotAllowedError("Input file must not be a symlink or junction.")
    if path.suffix.lower() != ".mp4":
        raise InvalidInputError("Only .mp4 inputs are accepted.")
    try:
        if path.stat().st_size <= 0:
            raise InvalidInputError("Input file is empty.")
    except OSError as exc:
        raise InvalidInputError("Input file could not be inspected.") from exc
    return path


def resolve_output_dir(roots: JobRoots, raw_path: object) -> Path:
    """Resolve a non-existing delivery directory strictly inside output_root."""
    path = _normalize_local_path(raw_path, error_cls=PathNotAllowedError)
    assert_no_links(path)
    key = path_key(path)
    root_key = roots.output_key
    if key == root_key:
        raise InvalidTargetError("output_dir must not be the output_root itself.")
    if not _contains(root_key, key):
        raise PathNotAllowedError("output_dir must be inside the configured output_root.")
    if path.name.lower().startswith(".partial-"):
        raise InvalidTargetError("output_dir must not use a reserved staging directory name.")
    try:
        exists = path.exists() or path.is_symlink()
    except OSError as exc:
        raise InvalidTargetError("output_dir could not be inspected.") from exc
    if exists:
        raise TargetExistsError("output_dir already exists; refusing to overwrite.")
    _check_existing_ancestors(path, error_cls=InvalidTargetError)
    return path


def resolve_target_key(path: Path | str) -> str:
    return path_key(path)


def partial_dir_for(output_dir: Path, job_id: str, attempt: int) -> Path:
    if (
        not isinstance(job_id, str)
        or not job_id
        or len(job_id) > 96
        or any(not (ch.isalnum() or ch in "_-") for ch in job_id)
    ):
        raise ValueError("Unsafe job id for staging directory.")
    if not isinstance(attempt, int) or isinstance(attempt, bool) or attempt < 1 or attempt > 1_000_000:
        raise ValueError("Invalid attempt number for staging directory.")
    return output_dir.parent / f".partial-{job_id}-{attempt}"


def remove_owned_partial(roots: JobRoots, output_dir: Path, job_id: str, attempt: int) -> bool:
    """Remove only ``.partial-<job_id>-<attempt>`` beneath our output tree, never through links."""
    try:
        partial = partial_dir_for(output_dir, job_id, attempt)
    except ValueError:
        return False
    parent_key = path_key(partial.parent)
    if not _contains(roots.output_key, parent_key):
        return False
    try:
        assert_no_links(partial.parent)
    except PathNotAllowedError:
        return False
    if _is_link(partial):
        return False
    try:
        if not partial.exists():
            return False
        if not partial.is_dir():
            return False
        shutil.rmtree(partial)
        return True
    except OSError:
        return False
