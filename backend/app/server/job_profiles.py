"""Strict request validation and profile graphs for the headless job API.

``JobRequest`` mirrors the public request contract from the headless design
(section 4). ``build_graph`` turns it into an independent, validated copy of
one of the built-in workflow templates, changing only language propagation and
the export burn-in switch. Source-clone dubbing is refused unless the caller
explicitly opts in with ``settings["allow_source_clone"] is True``.
"""

from __future__ import annotations

import copy
import json
from collections.abc import Mapping
from functools import lru_cache
from typing import Any, Literal
from types import SimpleNamespace

from pydantic import BaseModel, ConfigDict, Field, field_validator

from .workflows import build_node_types, builtin_workflow_templates, validate_workflow_document


PROFILE_TEMPLATES: dict[str, str] = {
    "subtitles_only": "youdub.subtitles",
    "full_dubbing": "youdub.subtitles-dubbing",
}

# The built-in Whisper/Qwen ASR, translation, VoxCPM2 and alignment nodes list
# these languages. Locale aliases are accepted at the boundary and folded to the
# canonical internal code used by the worker contracts.
_LANGUAGE_ALIASES: dict[str, str] = {
    "zh": "zh",
    "zh-cn": "zh",
    "zh-hans": "zh",
    "zh-sg": "zh",
    "en": "en",
    "en-us": "en",
    "en-gb": "en",
    "ja": "ja",
    "ja-jp": "ja",
}


class ProfileAuthorizationError(PermissionError):
    """Raised when source-clone dubbing was not explicitly authorized."""


def _internal_language(value: str, *, allow_auto: bool) -> str:
    lowered = value.lower()
    if allow_auto and lowered == "auto":
        return "auto"
    internal = _LANGUAGE_ALIASES.get(lowered)
    if internal is None:
        supported = "auto, en, zh, ja" if allow_auto else "en, zh, ja"
        raise ValueError(
            f"Unsupported {'source' if allow_auto else 'target'} language {value!r}; "
            f"expected one of: {supported}."
        )
    return internal


class SubtitleOptions(BaseModel):
    """Subtitle delivery switches; ``bilingual`` is carried for P3 delivery."""

    model_config = ConfigDict(extra="forbid", strict=True)

    bilingual: bool = True
    burn_in: bool = True


class JobRequest(BaseModel):
    """Strict public POST /api/v1/jobs request body (design section 4)."""

    model_config = ConfigDict(extra="forbid", strict=True)

    video_id: str
    input_path: str
    output_dir: str
    profile: Literal["subtitles_only", "full_dubbing"]
    source_language: str = "auto"
    target_language: str = "zh-CN"
    subtitle: SubtitleOptions = Field(default_factory=SubtitleOptions)

    @field_validator("video_id", "input_path", "output_dir")
    @classmethod
    def _must_not_be_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be blank")
        return value

    @field_validator("source_language")
    @classmethod
    def _validate_source_language(cls, value: str) -> str:
        _internal_language(value, allow_auto=True)
        return value

    @field_validator("target_language")
    @classmethod
    def _validate_target_language(cls, value: str) -> str:
        _internal_language(value, allow_auto=False)
        return value


@lru_cache(maxsize=1)
def _static_node_types() -> tuple[dict[str, Any], ...]:
    """Return the real built-in node catalog with every model unavailable.

    Graph validation is static: it checks node types, ports, wiring and
    acyclicity without probing or requiring local models or user providers.
    """
    settings = SimpleNamespace(
        config=SimpleNamespace(llm_providers=(), image_providers=()),
    )
    resources = SimpleNamespace(
        detect_compute_devices=lambda: [
            {"id": "cpu", "name": "CPU", "backend": "cpu", "available": True},
        ],
        installed_whisper_variants=lambda: [],
        installed_qwen_asr_variants=lambda: [],
        is_model_ready=lambda _model_id: False,
        yt_dlp_version=lambda: None,
    )
    return tuple(build_node_types(settings, resources))


def build_graph(request: JobRequest, settings: dict) -> dict:
    """Build an independent, validated workflow graph for a job profile.

    ``settings`` must be a mapping. ``settings["allow_source_clone"]`` must be
    the boolean ``True`` for ``full_dubbing``; subtitles-only jobs do not need
    it. Callers may optionally provide ``settings["node_types"]`` (for example
    the live catalog from ``build_node_types(settings_store, resources)``) to
    validate against; otherwise a static built-in catalog is used.
    """
    if not isinstance(request, JobRequest):
        raise TypeError("request must be a JobRequest")
    if not isinstance(settings, Mapping):
        raise TypeError("settings must be a mapping")

    if request.profile == "full_dubbing" and settings.get("allow_source_clone") is not True:
        raise ProfileAuthorizationError(
            "full_dubbing uses source voice cloning and requires "
            "settings['allow_source_clone'] to be explicitly True"
        )

    template_id = PROFILE_TEMPLATES[request.profile]
    template = next(
        (doc for doc in builtin_workflow_templates() if doc["id"] == template_id),
        None,
    )
    if template is None:
        raise ValueError(f"Built-in workflow template {template_id!r} is unavailable")

    graph = copy.deepcopy(template)
    source_language = _internal_language(request.source_language, allow_auto=True)
    target_language = _internal_language(request.target_language, allow_auto=False)
    burn_in = request.subtitle.burn_in

    for node in graph["nodes"]:
        if "autoContinue" not in node:
            raise ValueError(f"Workflow node {node.get('id')!r} has no autoContinue field")
        node["autoContinue"] = True
        config = node.get("config")
        if not isinstance(config, dict):
            raise ValueError(f"Workflow node {node.get('id')!r} has no config object")
        # Update only fields already declared by the built-in node schema.
        if "sourceLanguage" in config:
            config["sourceLanguage"] = source_language
        if "targetLanguage" in config:
            config["targetLanguage"] = target_language
        if "renderSubtitles" in config:
            config["renderSubtitles"] = burn_in

    node_types = settings.get("node_types")
    if node_types is None:
        node_types = _static_node_types()
    elif not isinstance(node_types, (list, tuple)):
        raise TypeError("settings['node_types'] must be a list or tuple of node type definitions")
    valid, diagnostics, _ = validate_workflow_document(graph, list(node_types))
    if not valid:
        raise ValueError(
            "Generated workflow graph is invalid: "
            + json.dumps(diagnostics, ensure_ascii=False, sort_keys=True)
        )
    return graph
