"""P2 path-root safety and job path validation tests."""

from __future__ import annotations

import os
import shutil
import uuid
from contextlib import contextmanager
from pathlib import Path

import pytest

from backend.app.server.job_paths import (
    InvalidInputError,
    InvalidTargetError,
    PathNotAllowedError,
    RootConfigError,
    TargetExistsError,
    partial_dir_for,
    remove_owned_partial,
    resolve_input_path,
    resolve_output_dir,
    resolve_target_key,
    validate_roots,
)

WORKTREE = Path(__file__).resolve().parents[3]


@pytest.fixture(autouse=True)
def default_test_device(monkeypatch):
    """Override the parent tmp_path-based fixture; these tests never need system temp."""
    monkeypatch.setenv("YOUDUB_DESKTOP_DATA_DIR", str(WORKTREE / ".pytest-jobs-runtime"))
    monkeypatch.setenv("DEVICE", "cpu")


@contextmanager
def worktree_tmp():
    parent = WORKTREE / ".pytest-jobs"
    parent.mkdir(exist_ok=True)
    path = parent / f"case-{uuid.uuid4().hex}"
    path.mkdir()
    try:
        yield path
    finally:
        shutil.rmtree(path, ignore_errors=True)
        try:
            parent.rmdir()
        except OSError:
            pass


def _roots(base: Path, **overrides):
    values = {
        "input_root": base / "input",
        "output_root": base / "output",
        "data_dir": base / "data",
        "config_dir": base / "config",
    }
    values.update(overrides)
    for key in ("input_root", "output_root", "data_dir", "config_dir"):
        if key in overrides:
            continue
        values[key].mkdir(parents=True, exist_ok=True)
    return validate_roots(**values)


def _make_junction(link: Path, target: Path) -> None:
    if os.name != "nt":
        pytest.skip("Windows junction test")
    import _winapi

    if not hasattr(_winapi, "CreateJunction"):
        pytest.skip("CreateJunction is unavailable on this Python build")
    try:
        _winapi.CreateJunction(str(target), str(link))
    except OSError as exc:  # pragma: no cover - environment dependent
        pytest.skip(f"Cannot create junction in this environment: {exc}")


def test_valid_roots_and_job_paths_are_normalized():
    with worktree_tmp() as base:
        roots = _roots(base)
        source = base / "input" / "downloads" / "abc.mp4"
        source.parent.mkdir()
        source.write_bytes(b"video-bytes")

        resolved_input = resolve_input_path(roots, str(source))
        assert resolved_input == source.resolve()
        assert resolved_input.is_file()

        # The leaf does not need to exist yet; parents may be created later.
        target = base / "output" / "finished" / "abc" / "full-v1"
        resolved_output = resolve_output_dir(roots, str(target))
        assert resolved_output == target.resolve()
        assert not target.exists()

        assert resolve_target_key(base / "output" / "Finished" / "ABC") == resolve_target_key(
            base / "output" / "finished" / "abc"
        )
        assert roots.input_root == (base / "input").resolve()
        assert roots.output_root == (base / "output").resolve()
        assert roots.data_dir == (base / "data").resolve()
        assert roots.config_dir == (base / "config").resolve()


@pytest.mark.parametrize("missing", ["input_root", "output_root", "data_dir", "config_dir"])
def test_roots_are_required(missing):
    with worktree_tmp() as base:
        for name in ("input", "output", "data", "config"):
            (base / name).mkdir()
        values = {
            "input_root": base / "input",
            "output_root": base / "output",
            "data_dir": base / "data",
            "config_dir": base / "config",
        }
        values[missing] = None
        with pytest.raises(RootConfigError):
            validate_roots(**values)


def test_roots_must_be_absolute_local_paths():
    with worktree_tmp() as base:
        for name in ("input", "output", "data", "config"):
            (base / name).mkdir()
        good = {
            "input_root": base / "input",
            "output_root": base / "output",
            "data_dir": base / "data",
            "config_dir": base / "config",
        }
        for bad in ("relative/input", "C:relative", "//server/share/input", r"\\?\C:\input", r"\\.\C:\input"):
            with pytest.raises(RootConfigError):
                validate_roots(**{**good, "input_root": bad})
        with pytest.raises(RootConfigError):
            validate_roots(**{**good, "input_root": "   "})


@pytest.mark.parametrize(
    "field,relative_to",
    [
        ("output_root", "input_root"),
        ("data_dir", "input_root"),
        ("data_dir", "output_root"),
        ("input_root", "output_root"),
        ("output_root", "data_dir"),
        ("config_dir", "input_root"),
        ("config_dir", "output_root"),
    ],
)
def test_roots_must_not_equal_or_nest_each_other(field, relative_to):
    with worktree_tmp() as base:
        for name in ("input", "output", "data", "config"):
            (base / name).mkdir()
        values = {
            "input_root": base / "input",
            "output_root": base / "output",
            "data_dir": base / "data",
            "config_dir": base / "config",
        }
        # Same path
        with pytest.raises(RootConfigError):
            validate_roots(**{**values, field: values[relative_to]})
        # Nested path (existing parents are allowed to be created)
        nested = values[relative_to] / "nested" / "child"
        with pytest.raises(RootConfigError):
            validate_roots(**{**values, field: nested})


def test_root_overlap_is_detected_case_insensitively():
    if os.name != "nt":
        pytest.skip("Windows case-insensitive directory comparison")
    with worktree_tmp() as base:
        for name in ("input", "output", "data", "config"):
            (base / name).mkdir()
        values = {
            "input_root": base / "input",
            "output_root": base / "output",
            "data_dir": base / "data",
            "config_dir": base / "config",
        }
        alias = Path(str(base / "input").upper())
        with pytest.raises(RootConfigError):
            validate_roots(**{**values, "output_root": alias})
        alias_child = Path(str(base / "output")) / "Nested"
        with pytest.raises(RootConfigError):
            validate_roots(**{**values, "data_dir": alias_child})


def test_junction_root_alias_is_rejected():
    with worktree_tmp() as base:
        for name in ("input", "output", "data", "config"):
            (base / name).mkdir()
        link = base / "alias"
        _make_junction(link, base / "input")
        values = {
            "input_root": base / "input",
            "output_root": base / "output",
            "data_dir": base / "data",
            "config_dir": base / "config",
        }
        with pytest.raises(RootConfigError):
            validate_roots(**{**values, "input_root": link})
        with pytest.raises(RootConfigError):
            validate_roots(**{**values, "data_dir": link / "data"})


def test_input_must_be_mp4_file_inside_input_root():
    with worktree_tmp() as base:
        roots = _roots(base)
        outside = base / "outside.mp4"
        outside.write_bytes(b"x")
        with pytest.raises(PathNotAllowedError):
            resolve_input_path(roots, str(outside))
        with pytest.raises(PathNotAllowedError):
            resolve_input_path(roots, str(roots.input_root))
        with pytest.raises(PathNotAllowedError):
            resolve_input_path(roots, "relative.mp4")
        with pytest.raises(PathNotAllowedError):
            resolve_input_path(roots, r"\\server\share\a.mp4")

        with pytest.raises(InvalidInputError):
            resolve_input_path(roots, str(base / "input" / "missing.mp4"))
        wrong_suffix = base / "input" / "movie.mov"
        wrong_suffix.write_bytes(b"x")
        with pytest.raises(InvalidInputError):
            resolve_input_path(roots, str(wrong_suffix))
        empty = base / "input" / "empty.mp4"
        empty.write_bytes(b"")
        with pytest.raises(InvalidInputError):
            resolve_input_path(roots, str(empty))
        directory = base / "input" / "dir.mp4"
        directory.mkdir()
        with pytest.raises(InvalidInputError):
            resolve_input_path(roots, str(directory))

        escape = base / "input" / ".." / "outside.mp4"
        with pytest.raises(PathNotAllowedError):
            resolve_input_path(roots, str(escape))


def test_input_path_through_junction_is_rejected_even_when_target_is_outside():
    with worktree_tmp() as base:
        roots = _roots(base)
        outside_dir = base / "outside"
        outside_dir.mkdir()
        (outside_dir / "secret.mp4").write_bytes(b"bytes")
        link = base / "input" / "alias"
        _make_junction(link, outside_dir)
        with pytest.raises(PathNotAllowedError):
            resolve_input_path(roots, str(link / "secret.mp4"))


def test_output_path_validation_and_conflicts():
    with worktree_tmp() as base:
        roots = _roots(base)
        outside = base / "elsewhere" / "v1"
        with pytest.raises(PathNotAllowedError):
            resolve_output_dir(roots, str(outside))
        with pytest.raises(InvalidTargetError):
            resolve_output_dir(roots, str(roots.output_root))
        with pytest.raises(PathNotAllowedError):
            resolve_output_dir(roots, "relative/v1")
        with pytest.raises(PathNotAllowedError):
            resolve_output_dir(roots, r"\\server\share\v1")

        existing_dir = base / "output" / "exists"
        existing_dir.mkdir()
        with pytest.raises(TargetExistsError):
            resolve_output_dir(roots, str(existing_dir))
        existing_file = base / "output" / "exists.txt"
        existing_file.write_bytes(b"x")
        with pytest.raises(TargetExistsError):
            resolve_output_dir(roots, str(existing_file))
        with pytest.raises(InvalidTargetError):
            resolve_output_dir(roots, str(existing_file / "child"))
        with pytest.raises(InvalidTargetError):
            resolve_output_dir(roots, str(base / "output" / ".partial-j_1-1"))

        escape = base / "output" / ".." / "elsewhere" / "v1"
        with pytest.raises(PathNotAllowedError):
            resolve_output_dir(roots, str(escape))


def test_output_path_through_junction_is_rejected():
    with worktree_tmp() as base:
        roots = _roots(base)
        outside_dir = base / "outside"
        outside_dir.mkdir()
        link = base / "output" / "alias"
        _make_junction(link, outside_dir)
        with pytest.raises(PathNotAllowedError):
            resolve_output_dir(roots, str(link / "v1"))
        # Existing redirected target through the alias is also never accepted.
        (outside_dir / "already").mkdir()
        with pytest.raises(PathNotAllowedError):
            resolve_output_dir(roots, str(link / "already"))


def test_partial_dir_and_owned_cleanup_never_follow_links():
    with worktree_tmp() as base:
        roots = _roots(base)
        target = base / "output" / "finished" / "abc"
        partial = partial_dir_for(target, "j_abc", 2)
        assert partial == target.parent / ".partial-j_abc-2"
        partial.mkdir(parents=True)
        (partial / "result.json").write_text("{}", encoding="utf-8")
        sibling = target.parent / ".partial-j_other-2"
        sibling.mkdir()
        victim = base / "victim"
        victim.mkdir()
        (victim / "keep.txt").write_text("keep", encoding="utf-8")

        assert remove_owned_partial(roots, target, "j_abc", 2) is True
        assert not partial.exists()
        assert sibling.is_dir()
        assert victim.is_dir()

        # A junction named like our staging directory must never be traversed.
        link = target.parent / ".partial-j_abc-9"
        _make_junction(link, victim)
        assert remove_owned_partial(roots, target, "j_abc", 9) is False
        assert (victim / "keep.txt").read_text(encoding="utf-8") == "keep"
        assert link.exists()


def test_partial_dir_for_rejects_unsafe_components():
    target = Path("D:/videos/finished/abc")
    for job_id in ("", "..", "../x", "j/1", "j\\1", "j:1"):
        with pytest.raises(ValueError):
            partial_dir_for(target, job_id, 1)
    with pytest.raises(ValueError):
        partial_dir_for(target, "j_abc", 0)
