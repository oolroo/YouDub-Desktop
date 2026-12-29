"""P1 contract tests for strict headless job requests and profile graphs."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from types import SimpleNamespace

import pytest
from pydantic import ValidationError

from backend.app.server.workflows import (
    builtin_workflow_templates,
    validate_workflow_document,
)


SUBTITLES_ONLY_NODES = ["prepare", "recognize", "translate", "export"]
FULL_DUBBING_NODES = [
    "prepare",
    "separate",
    "recognize",
    "translate",
    "reference",
    "synthesize",
    "mix",
    "align",
    "export",
]
SUBTITLE_OUTPUT_SOURCES = {
    "source-subtitles": "sourceSubtitles",
    "translated-subtitles": "translatedSubtitles",
}


@pytest.fixture(autouse=True)
def default_test_device(monkeypatch):
    """Avoid the parent fixture's system-temp directory in restricted runners."""
    monkeypatch.setenv(
        "YOUDUB_DESKTOP_DATA_DIR",
        str(Path(__file__).resolve().parents[3] / ".pytest-headless-profiles-runtime"),
    )
    monkeypatch.setenv("DEVICE", "cpu")


def _valid_payload(**overrides):
    payload = {
        "video_id": "abc123",
        "input_path": "D:/videos/downloads/abc123.mp4",
        "output_dir": "D:/videos/finished/abc123/full-v1",
        "profile": "full_dubbing",
    }
    payload.update(overrides)
    return payload


def _request(
    *,
    profile: str = "full_dubbing",
    source_language: str = "auto",
    target_language: str = "zh-CN",
    bilingual: bool = True,
    burn_in: bool = True,
):
    from backend.app.server.job_profiles import JobRequest

    return JobRequest(
        **_valid_payload(profile=profile),
        source_language=source_language,
        target_language=target_language,
        subtitle={"bilingual": bilingual, "burn_in": burn_in},
    )


def _deterministic_node_types() -> list[dict]:
    """Build the real node catalog without providers, models, or user config."""
    from backend.app.server.workflows import build_node_types

    settings = SimpleNamespace(
        config=SimpleNamespace(llm_providers=[], image_providers=[]),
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
    return build_node_types(settings, resources)


def _settings_for(profile: str) -> dict:
    return {"allow_source_clone": profile == "full_dubbing"}


def _nodes(graph: dict) -> dict[str, dict]:
    return {node["id"]: node for node in graph["nodes"]}


def test_request_defaults_match_section_4_contract():
    from backend.app.server.job_profiles import JobRequest, SubtitleOptions

    request = JobRequest(**_valid_payload())

    assert request.model_dump() == {
        "video_id": "abc123",
        "input_path": "D:/videos/downloads/abc123.mp4",
        "output_dir": "D:/videos/finished/abc123/full-v1",
        "profile": "full_dubbing",
        "source_language": "auto",
        "target_language": "zh-CN",
        "subtitle": {"bilingual": True, "burn_in": True},
    }
    assert isinstance(request.subtitle, SubtitleOptions)
    assert request.subtitle.bilingual is True
    assert request.subtitle.burn_in is True


@pytest.mark.parametrize("field", ["video_id", "input_path", "output_dir", "profile"])
def test_request_requires_each_mandatory_field(field):
    from backend.app.server.job_profiles import JobRequest

    payload = _valid_payload()
    del payload[field]
    with pytest.raises(ValidationError):
        JobRequest.model_validate(payload)


@pytest.mark.parametrize(
    "payload",
    [
        _valid_payload(allow_source_clone=True),
        _valid_payload(extra="unexpected"),
        _valid_payload(subtitle={"bilingual": True, "burn_in": True, "mode": "bilingual"}),
        _valid_payload(subtitle={"bilingual": True, "unknown": False}),
    ],
)
def test_request_rejects_unknown_top_level_and_nested_fields(payload):
    from backend.app.server.job_profiles import JobRequest

    with pytest.raises(ValidationError):
        JobRequest.model_validate(payload)


def test_request_accepts_partial_or_missing_subtitle_defaults():
    from backend.app.server.job_profiles import JobRequest

    for subtitle, expected in [
        ({}, {"bilingual": True, "burn_in": True}),
        ({"bilingual": False}, {"bilingual": False, "burn_in": True}),
        ({"burn_in": False}, {"bilingual": True, "burn_in": False}),
    ]:
        request = JobRequest.model_validate(_valid_payload(subtitle=subtitle))
        assert request.subtitle.model_dump() == expected

    without_subtitle = JobRequest.model_validate(_valid_payload())
    assert without_subtitle.subtitle.model_dump() == {"bilingual": True, "burn_in": True}


@pytest.mark.parametrize(
    "overrides",
    [
        {"profile": "dubbing"},
        {"profile": "youdub.dubbing"},
        {"profile": "youdub.subtitles"},
        {"profile": "subtitles_only", "subtitle": {"bilingual": "true"}},
        {"profile": "subtitles_only", "subtitle": {"bilingual": 1}},
        {"profile": "subtitles_only", "subtitle": {"burn_in": "false"}},
        {"profile": "subtitles_only", "subtitle": {"burn_in": 0}},
        {"profile": "subtitles_only", "subtitle": True},
        {"video_id": 123},
        {"video_id": None},
        {"video_id": ""},
        {"video_id": "   "},
        {"input_path": 123},
        {"input_path": ""},
        {"input_path": "   "},
        {"output_dir": ""},
        {"output_dir": "   "},
        {"source_language": 5},
        {"target_language": None},
    ],
)
def test_request_is_strict_about_types_and_identifiers(overrides):
    from backend.app.server.job_profiles import JobRequest

    with pytest.raises(ValidationError):
        JobRequest.model_validate(_valid_payload(**overrides))


@pytest.mark.parametrize(
    ("source_language", "target_language"),
    [
        ("auto", "zh-CN"),
        ("auto", "zh"),
        ("en", "zh-CN"),
        ("en", "ja"),
        ("ja", "en"),
        ("zh", "en"),
    ],
)
def test_request_preserves_supported_public_languages(source_language, target_language):
    from backend.app.server.job_profiles import JobRequest

    request = JobRequest.model_validate(
        _valid_payload(source_language=source_language, target_language=target_language)
    )

    assert request.source_language == source_language
    assert request.target_language == target_language


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("source_language", "fr"),
        ("source_language", "none"),
        ("source_language", ""),
        ("source_language", " en"),
        ("target_language", "auto"),
        ("target_language", "fr"),
        ("target_language", "zh-TW"),
        ("target_language", "zh-Hant"),
        ("target_language", ""),
    ],
)
def test_request_rejects_languages_outside_the_model_support_list(field, value):
    from backend.app.server.job_profiles import JobRequest

    with pytest.raises(ValidationError):
        JobRequest.model_validate(_valid_payload(**{field: value}))


def test_subtitles_only_graph_matches_contract_and_validates():
    from backend.app.server.job_profiles import build_graph

    graph = build_graph(_request(profile="subtitles_only"), {"allow_source_clone": False})

    assert graph["id"] == "youdub.subtitles"
    assert [node["id"] for node in graph["nodes"]] == SUBTITLES_ONLY_NODES
    assert [node["type"] for node in graph["nodes"]] == [
        "youdub.prepare",
        "youdub.transcribe",
        "youdub.translate",
        "youdub.export",
    ]
    assert all(node["autoContinue"] is True for node in graph["nodes"])
    assert [port["id"] for port in graph["inputs"]] == ["video"]
    assert [port["id"] for port in graph["outputs"]] == [
        "video",
        "source-subtitles",
        "translated-subtitles",
    ]
    assert [port["schemaId"] for port in graph["outputs"]] == [
        "video/mp4/v1",
        "application/x-subrip/v1",
        "application/x-subrip/v1",
    ]

    valid, diagnostics, topological_order = validate_workflow_document(
        graph, _deterministic_node_types()
    )
    assert valid is True
    assert diagnostics == []
    assert topological_order == SUBTITLES_ONLY_NODES


def test_full_dubbing_graph_matches_contract_and_validates():
    from backend.app.server.job_profiles import build_graph

    graph = build_graph(
        _request(profile="full_dubbing"),
        {"allow_source_clone": True, "node_types": _deterministic_node_types()},
    )

    assert graph["id"] == "youdub.subtitles-dubbing"
    assert [node["id"] for node in graph["nodes"]] == FULL_DUBBING_NODES
    nodes = _nodes(graph)
    assert nodes["align"]["type"] == "youdub.align"
    assert nodes["synthesize"]["type"] == "youdub.synthesize"
    assert nodes["mix"]["type"] == "youdub.mix"
    assert all(node["autoContinue"] is True for node in graph["nodes"])
    assert [port["id"] for port in graph["inputs"]] == ["video"]
    assert [port["id"] for port in graph["outputs"]] == [
        "video",
        "audio",
        "source-subtitles",
        "translated-subtitles",
    ]
    aligned_edge = next(
        edge for edge in graph["edges"] if edge["target"] == {"nodeId": "export", "portId": "alignedSubtitles"}
    )
    assert aligned_edge["source"] == {"nodeId": "align", "portId": "alignedSubtitles"}

    valid, diagnostics, topological_order = validate_workflow_document(
        graph, _deterministic_node_types()
    )
    assert valid is True
    assert diagnostics == []
    assert topological_order == FULL_DUBBING_NODES


@pytest.mark.parametrize(
    ("profile", "source_language", "target_language", "internal_source", "internal_target"),
    [
        ("subtitles_only", "auto", "zh-CN", "auto", "zh"),
        ("subtitles_only", "en", "ja", "en", "ja"),
        ("subtitles_only", "auto", "zh", "auto", "zh"),
        ("full_dubbing", "auto", "zh-CN", "auto", "zh"),
        ("full_dubbing", "en", "ja", "en", "ja"),
        ("full_dubbing", "ja", "en", "ja", "en"),
    ],
)
def test_language_propagation_for_both_profiles(
    profile, source_language, target_language, internal_source, internal_target
):
    from backend.app.server.job_profiles import build_graph

    graph = build_graph(
        _request(
            profile=profile,
            source_language=source_language,
            target_language=target_language,
        ),
        _settings_for(profile),
    )
    nodes = _nodes(graph)

    assert nodes["recognize"]["config"]["sourceLanguage"] == internal_source
    assert nodes["translate"]["config"]["sourceLanguage"] == internal_source
    assert nodes["translate"]["config"]["targetLanguage"] == internal_target
    assert nodes["export"]["config"]["sourceLanguage"] == internal_source
    assert nodes["export"]["config"]["targetLanguage"] == internal_target
    for node in graph["nodes"]:
        config = node.get("config") or {}
        if "sourceLanguage" in config:
            assert config["sourceLanguage"] == internal_source, node["id"]
        if "targetLanguage" in config:
            assert config["targetLanguage"] == internal_target, node["id"]

    if profile == "full_dubbing":
        assert nodes["synthesize"]["config"]["targetLanguage"] == internal_target
        assert nodes["align"]["config"]["targetLanguage"] == internal_target
    else:
        assert all(
            node["type"] not in {"youdub.synthesize", "youdub.align", "youdub.separate", "youdub.mix", "youdub.reference"}
            for node in graph["nodes"]
        )


@pytest.mark.parametrize("profile", ["subtitles_only", "full_dubbing"])
@pytest.mark.parametrize("bilingual", [False, True])
@pytest.mark.parametrize("burn_in", [False, True])
def test_subtitle_flags_preserve_sidecar_declarations_and_node_schema(profile, bilingual, burn_in):
    from backend.app.server.job_profiles import build_graph

    request = _request(profile=profile, bilingual=bilingual, burn_in=burn_in)
    graph = build_graph(request, _settings_for(profile))
    template = next(doc for doc in builtin_workflow_templates() if doc["id"] == graph["id"])

    assert request.subtitle.model_dump() == {"bilingual": bilingual, "burn_in": burn_in}
    export = _nodes(graph)["export"]
    assert export["config"]["renderSubtitles"] is burn_in
    assert "bilingual" not in json.dumps(graph, ensure_ascii=False)
    assert set(graph) == set(template)

    outputs = {port["id"]: port for port in graph["outputs"]}
    for output_id, export_port in SUBTITLE_OUTPUT_SOURCES.items():
        assert outputs[output_id]["schemaId"] == "application/x-subrip/v1"
        assert outputs[output_id]["required"] is True
        assert outputs[output_id]["source"] == {"nodeId": "export", "portId": export_port}

    template_nodes = {node["id"]: node for node in template["nodes"]}
    for node in graph["nodes"]:
        original = template_nodes[node["id"]]
        assert set(node) == set(original)
        assert set(node["config"]) == set(original["config"])
        assert node["type"] == original["type"]
        assert node["typeVersion"] == original["typeVersion"]
        assert node["provider"] == original["provider"]


@pytest.mark.parametrize("profile", ["subtitles_only", "full_dubbing"])
def test_graph_changes_only_whitelisted_params_and_preserves_template_defaults(profile):
    from backend.app.server.job_profiles import build_graph

    settings = _settings_for(profile)
    settings_snapshot = copy.deepcopy(settings)
    request = _request(
        profile=profile,
        source_language="en",
        target_language="ja",
        bilingual=True,
        burn_in=False,
    )
    request_snapshot = request.model_dump()
    graph = build_graph(request, settings)
    template = next(doc for doc in builtin_workflow_templates() if doc["id"] == graph["id"])

    assert settings == settings_snapshot
    assert request.model_dump() == request_snapshot
    assert set(graph) == set(template)
    for key in ("format", "formatVersion", "id", "title", "edges", "inputs", "outputs", "presentation"):
        assert graph[key] == template[key], key
    assert [node["id"] for node in graph["nodes"]] == [node["id"] for node in template["nodes"]]
    for node, original in zip(graph["nodes"], template["nodes"], strict=True):
        assert set(node) == set(original)
        for key in set(node) - {"config"}:
            assert node[key] == original[key], (node["id"], key)
        assert set(node["config"]) == set(original["config"])
        for key, value in node["config"].items():
            if key in {"sourceLanguage", "targetLanguage", "renderSubtitles"}:
                continue
            assert value == original["config"][key], (node["id"], key)
        assert node["autoContinue"] is True

    nodes = _nodes(graph)
    assert nodes["recognize"]["provider"] == {
        "id": "whisper",
        "model": "large-v3-turbo",
        "device": "auto",
    }
    assert nodes["translate"]["provider"] == {"id": "openai"}
    assert nodes["export"]["provider"] == {"id": "youdub.media"}
    if profile == "full_dubbing":
        assert nodes["synthesize"]["provider"] == {
            "id": "voxcpm",
            "model": "VoxCPM2",
            "device": "auto",
        }
        assert nodes["synthesize"]["config"]["voice"] == {"mode": "source_clone"}
        assert nodes["align"]["provider"] == {
            "id": "qwen",
            "model": "Qwen3-ForcedAligner-0.6B-hf",
            "device": "auto",
        }


def test_builds_are_independent_and_consecutive_jobs_do_not_pollute_templates():
    from backend.app.server.job_profiles import build_graph

    templates_before = copy.deepcopy(builtin_workflow_templates())
    zh_request = _request(
        profile="full_dubbing", source_language="en", target_language="zh-CN"
    )
    sub_request = _request(
        profile="subtitles_only", source_language="en", target_language="ja"
    )
    ja_request = _request(
        profile="full_dubbing", source_language="ja", target_language="en"
    )

    zh_graph = build_graph(zh_request, {"allow_source_clone": True})
    sub_graph = build_graph(sub_request, {"allow_source_clone": False})
    ja_graph = build_graph(ja_request, {"allow_source_clone": True})

    assert builtin_workflow_templates() == templates_before
    assert _nodes(zh_graph)["translate"]["config"] == {
        "sourceLanguage": "en",
        "targetLanguage": "zh",
    }
    assert _nodes(sub_graph)["translate"]["config"] == {
        "sourceLanguage": "en",
        "targetLanguage": "ja",
    }
    assert _nodes(ja_graph)["translate"]["config"] == {
        "sourceLanguage": "ja",
        "targetLanguage": "en",
    }

    assert zh_graph is not ja_graph
    assert zh_graph["edges"] is not ja_graph["edges"]
    for left, right in zip(zh_graph["nodes"], ja_graph["nodes"], strict=True):
        assert left is not right
        assert left["config"] is not right["config"]
        assert left["provider"] is not right["provider"]

    fresh = build_graph(zh_request, {"allow_source_clone": True})
    assert fresh == zh_graph
    assert fresh is not zh_graph

    zh_graph["id"] = "mutated"
    zh_graph["nodes"][0]["id"] = "mutated"
    zh_graph["nodes"][2]["provider"]["model"] = "mutated-model"
    zh_graph["nodes"][2]["config"]["sourceLanguage"] = "ja"
    zh_graph["edges"].clear()
    zh_graph["outputs"].clear()

    rebuilt = build_graph(zh_request, {"allow_source_clone": True})
    assert rebuilt["id"] == "youdub.subtitles-dubbing"
    assert _nodes(rebuilt)["recognize"]["provider"]["model"] == "large-v3-turbo"
    assert _nodes(rebuilt)["recognize"]["config"]["sourceLanguage"] == "en"
    assert rebuilt["edges"] and rebuilt["outputs"]
    assert ja_graph == build_graph(ja_request, {"allow_source_clone": True})
    assert _nodes(ja_graph)["recognize"]["config"]["sourceLanguage"] == "ja"
    assert builtin_workflow_templates() == templates_before


class _TruthyAuthorization:
    def __bool__(self):
        return True


def test_dubbing_requires_explicit_boolean_true_allow_source_clone():
    from backend.app.server.job_profiles import ProfileAuthorizationError, build_graph

    request = _request(profile="full_dubbing")
    templates_before = copy.deepcopy(builtin_workflow_templates())
    rejected = [
        {},
        {"allow_source_clone": False},
        {"allow_source_clone": None},
        {"allow_source_clone": 1},
        {"allow_source_clone": 0},
        {"allow_source_clone": "true"},
        {"allow_source_clone": "True"},
        {"allow_source_clone": [True]},
        {"allow_source_clone": {"enabled": True}},
        {"allow_source_clone": _TruthyAuthorization()},
    ]
    for settings in rejected:
        with pytest.raises(ProfileAuthorizationError) as exc_info:
            build_graph(request, settings)
        assert isinstance(exc_info.value, PermissionError)
        assert "allow_source_clone" in str(exc_info.value)

    assert builtin_workflow_templates() == templates_before
    graph = build_graph(request, {"allow_source_clone": True})
    assert [node["id"] for node in graph["nodes"]] == FULL_DUBBING_NODES


@pytest.mark.parametrize(
    "settings",
    [
        {},
        {"allow_source_clone": False},
        {"allow_source_clone": 1},
        {"allow_source_clone": "true"},
    ],
)
def test_subtitles_only_does_not_require_source_clone_authorization(settings):
    from backend.app.server.job_profiles import build_graph

    graph = build_graph(_request(profile="subtitles_only"), settings)

    assert [node["id"] for node in graph["nodes"]] == SUBTITLES_ONLY_NODES
    assert all(node["type"] != "youdub.synthesize" for node in graph["nodes"])


def test_build_graph_fails_closed_when_injected_node_catalog_cannot_validate_graph():
    from backend.app.server.job_profiles import build_graph

    catalog = _deterministic_node_types()
    without_align = [node for node in catalog if node["type"] != "youdub.align"]

    with pytest.raises(ValueError, match="invalid"):
        build_graph(
            _request(profile="full_dubbing"),
            {"allow_source_clone": True, "node_types": without_align},
        )


def test_build_graph_rejects_wrong_argument_types():
    from backend.app.server.job_profiles import JobRequest, build_graph

    request = _request(profile="subtitles_only")
    with pytest.raises(TypeError):
        build_graph(request.model_dump(), {})
    with pytest.raises(TypeError):
        build_graph(request, None)
    with pytest.raises(TypeError):
        build_graph(request, [])
    with pytest.raises(ValidationError):
        JobRequest()
