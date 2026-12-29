"""P0 characterization of the existing headless-relevant workflow boundary."""

from __future__ import annotations

import copy
import json
import shutil
import subprocess
import uuid
import wave
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace

import pytest

from backend.app.server.workflows import (
    build_node_types,
    builtin_workflow_templates,
    validate_workflow_document,
)


EXPECTED_TEMPLATE_ORDER = [
    "youdub.subtitles",
    "youdub.dubbing",
    "youdub.subtitles-dubbing",
    "youdub.audio-subtitles",
    "youdub.audio-dubbing",
]

EXPECTED_INPUT_OUTPUT_IDS = {
    "youdub.subtitles": (
        ["video"],
        ["video", "source-subtitles", "translated-subtitles"],
    ),
    "youdub.dubbing": (
        ["video"],
        ["video", "audio"],
    ),
    "youdub.subtitles-dubbing": (
        ["video"],
        ["video", "audio", "source-subtitles", "translated-subtitles"],
    ),
    "youdub.audio-subtitles": (
        ["audio"],
        ["source-subtitles", "translated-subtitles"],
    ),
    "youdub.audio-dubbing": (
        ["audio"],
        ["audio"],
    ),
}

EXPECTED_TOPOLOGICAL_ORDER = {
    "youdub.subtitles": ["prepare", "recognize", "translate", "export"],
    "youdub.dubbing": [
        "prepare", "separate", "recognize", "translate", "reference",
        "synthesize", "mix", "export",
    ],
    "youdub.subtitles-dubbing": [
        "prepare", "separate", "recognize", "translate", "reference",
        "synthesize", "mix", "align", "export",
    ],
    "youdub.audio-subtitles": ["prepare", "recognize", "translate", "export"],
    "youdub.audio-dubbing": [
        "prepare", "separate", "recognize", "translate", "reference",
        "synthesize", "mix", "export",
    ],
}

EXPECTED_ALIGN_WIRING = {
    ("synthesize", "speechAudio", "align", "speechAudio"),
    ("mix", "dubbedTimeline", "align", "dubbedTimeline"),
    ("recognize", "transcript", "align", "transcript"),
    ("translate", "translation", "align", "translation"),
    ("align", "alignedSubtitles", "export", "alignedSubtitles"),
}


@pytest.fixture(autouse=True)
def default_test_device(monkeypatch):
    """Override the parent tmp_path fixture so these tests need no system temp."""
    monkeypatch.setenv(
        "YOUDUB_DESKTOP_DATA_DIR",
        str(Path(__file__).resolve().parents[3] / ".pytest-headless-baseline-runtime"),
    )
    monkeypatch.setenv("DEVICE", "cpu")


def _templates_by_id() -> dict[str, dict]:
    return {doc["id"]: doc for doc in builtin_workflow_templates()}


def _deterministic_node_types() -> list[dict]:
    """Build the real catalog without providers, downloaded models, or UI."""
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


def test_builtin_template_order_and_exact_input_output_ids():
    templates = builtin_workflow_templates()
    assert [doc["id"] for doc in templates] == EXPECTED_TEMPLATE_ORDER
    for doc in templates:
        template_id = doc["id"]
        assert doc["format"] == "youdub.workflow"
        assert doc["formatVersion"] == 1
        input_ids, output_ids = EXPECTED_INPUT_OUTPUT_IDS[template_id]
        assert [port["id"] for port in doc["inputs"]] == input_ids, template_id
        assert [port["id"] for port in doc["outputs"]] == output_ids, template_id


def test_builtin_templates_enable_automatic_continuation_for_every_node():
    for doc in builtin_workflow_templates():
        assert doc["nodes"], doc["id"]
        assert all(node.get("autoContinue") is True for node in doc["nodes"]), doc["id"]


def test_subtitles_dubbing_template_has_exact_align_node_and_wiring():
    templates = _templates_by_id()
    both = templates["youdub.subtitles-dubbing"]
    align_nodes = [node for node in both["nodes"] if node["id"] == "align"]
    assert align_nodes == [
        {
            "id": "align",
            "type": "youdub.align",
            "typeVersion": "1.0.0",
            "provider": {
                "id": "qwen",
                "model": "Qwen3-ForcedAligner-0.6B-hf",
                "device": "auto",
            },
            "config": {"targetLanguage": "zh"},
            "autoContinue": True,
        }
    ]
    align_wiring = {
        (
            edge["source"]["nodeId"],
            edge["source"]["portId"],
            edge["target"]["nodeId"],
            edge["target"]["portId"],
        )
        for edge in both["edges"]
        if "align" in {edge["source"]["nodeId"], edge["target"]["nodeId"]}
    }
    assert align_wiring == EXPECTED_ALIGN_WIRING
    assert next(n for n in both["nodes"] if n["id"] == "export")["config"]["renderSubtitles"] is True

    dubbing = templates["youdub.dubbing"]
    assert all(node["type"] != "youdub.align" for node in dubbing["nodes"])
    assert next(n for n in dubbing["nodes"] if n["id"] == "export")["config"]["renderSubtitles"] is False


def test_builtin_templates_validate_statically_without_ready_models():
    node_types = _deterministic_node_types()
    for node_type in (
        "youdub.transcribe", "youdub.translate", "youdub.separate",
        "youdub.synthesize", "youdub.align",
    ):
        node = next(item for item in node_types if item["type"] == node_type)
        assert node["provider"]["ready"] is False, node_type

    for doc in builtin_workflow_templates():
        valid, diagnostics, topological_order = validate_workflow_document(doc, node_types)
        assert valid is True, doc["id"]
        assert diagnostics == [], doc["id"]
        assert topological_order == EXPECTED_TOPOLOGICAL_ORDER[doc["id"]], doc["id"]


def test_validator_rejects_missing_translation_wiring_into_align():
    both = copy.deepcopy(_templates_by_id()["youdub.subtitles-dubbing"])
    both["edges"] = [edge for edge in both["edges"] if edge["id"] != "b4"]

    valid, diagnostics, _ = validate_workflow_document(both, _deterministic_node_types())

    assert valid is False
    assert diagnostics == [
        {
            "nodeId": "align",
            "portId": "translation",
            "code": "MISSING_REQUIRED_INPUT",
            "message": "Required input translation on node align is not connected.",
        }
    ]


@contextmanager
def _worktree_tempdir():
    """Keep worker-test files inside the worktree instead of sandboxed system temp."""
    parent = Path(__file__).resolve().parents[3] / ".pytest-headless-baseline"
    parent.mkdir(parents=True, exist_ok=True)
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


def test_worker_export_burn_off_keeps_dubbing_sidecars(monkeypatch):
    """Exercise execute_spec -> export.run, stubbing only the FFmpeg renderer."""
    from backend.app.server.stage_worker import execute_spec
    from backend.app.v1 import export

    with _worktree_tempdir() as root:
        work = root / "work"
        work.mkdir()
        video = work / "input.mp4"
        video.write_bytes(b"placeholder-video")
        media_info = work / "mediaInfo.json"
        media_info.write_text(
            json.dumps({"duration_ms": 1000, "width": 320, "height": 180}),
            encoding="utf-8",
        )
        transcript = work / "transcript.json"
        transcript.write_text(
            json.dumps(
                {
                    "detected_language": "en",
                    "segments": [
                        {
                            "id": "segment-000001",
                            "start_ms": 0,
                            "end_ms": 1000,
                            "text": "Hello world.",
                        }
                    ],
                }
            ),
            encoding="utf-8",
        )
        translation = work / "translation.json"
        translation.write_text(
            json.dumps(
                {
                    "source_language": "en",
                    "target_language": "zh",
                    "segments": [
                        {"segment_id": "segment-000001", "text": "你好世界。"}
                    ],
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        alignment = work / "alignment.json"
        alignment.write_text(
            json.dumps(
                {
                    "segments": [
                        {
                            "segment_id": "segment-000001",
                            "source_start_ms": 0,
                            "source_end_ms": 1000,
                            "dubbed_start_ms": 50,
                            "dubbed_end_ms": 950,
                        }
                    ]
                }
            ),
            encoding="utf-8",
        )
        mixed_audio = work / "mixed.wav"
        with wave.open(str(mixed_audio), "wb") as wav:
            wav.setnchannels(1)
            wav.setsampwidth(2)
            wav.setframerate(16000)
            wav.writeframes(b"\x00\x00" * 16000)

        render_calls: list[list[str]] = []

        def fake_render(command: list[str], **_kwargs):
            render_calls.append(command)
            Path(command[-1]).write_bytes(b"stub-rendered-video")
            return subprocess.CompletedProcess(command, 0, "", "")

        monkeypatch.setattr(export, "ffmpeg_binary", lambda: "ffmpeg")
        monkeypatch.setattr(export, "_select_video_encoders", lambda _executable: ["libx264"])
        monkeypatch.setattr(export.media, "run_media", fake_render)

        result = execute_spec(
            {
                "operation": "media.export/v1",
                "workDir": str(work),
                "config": {
                    "sourceLanguage": "en",
                    "targetLanguage": "zh",
                    "renderSubtitles": False,
                },
                "provider": {"id": "youdub.media"},
                "inputFiles": {
                    "video": str(video),
                    "mediaInfo": str(media_info),
                    "transcript": str(transcript),
                    "translation": str(translation),
                    "finalAudio": str(mixed_audio),
                    "dubbedTimeline": str(alignment),
                },
                "hasDubbing": True,
                "hasSubtitles": True,
            }
        )

        artifacts = {key: Path(value) for key, value in result["artifacts"].items()}
        assert set(artifacts) == {
            "video", "audio", "sourceSubtitles", "translatedSubtitles",
        }
        assert all(path.is_file() and path.stat().st_size > 0 for path in artifacts.values())
        assert "Hello world" in artifacts["sourceSubtitles"].read_text(encoding="utf-8")
        assert "你好世界" in artifacts["translatedSubtitles"].read_text(encoding="utf-8")
        assert artifacts["audio"].read_bytes() == mixed_audio.read_bytes()
        assert artifacts["video"].read_bytes() == b"stub-rendered-video"
        assert len(render_calls) == 1
        assert "-vf" not in render_calls[0]
        assert all("subtitles=" not in token for token in render_calls[0])
