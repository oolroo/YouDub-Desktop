# Headless P0 基线

日期：2026-12-29

分支/工作树：`feature/headless-jobs`（`.worktrees/headless`）

范围：仅记录现有工作流模板、静态校验和 `media.export/v1` worker 边界；不修改生产代码或原有测试。

## 已核实的前提

- 使用工作树内 `.venv`：Python 3.12.15、pytest 9.2.0。
- 定向测试直接调用模板构造、静态校验和 `stage_worker.execute_spec()`，由 worker 调用真实 `export.run()`。不启动前端或 FastAPI，也不请求外部服务。
- 证据范围：模板清单、默认值、应用入口及 `hasSubtitles=false` 的行为来自源码检查；测试只核对自动继续标志，不证明运行时不会暂停。全量结果来自主协调者的独立运行。
- 模板与校验测试使用确定性的内存设置：没有 LLM/图片供应商，模型均标记为未安装；`build_node_types()` 仍能生成节点目录，5 个内置模板都通过静态校验。静态校验通过只说明类型、端口、必填输入和无环，不代表模型或运行时已就绪。
- worker 测试使用工作树内的临时目录，并在测试模块中覆盖父级 `default_test_device` autouse fixture，避免 pytest `tmp_path` 在 Windows 沙箱触发 `WinError 5`。父级 `backend/tests/conftest.py` 未修改，测试结束时尝试清理临时目录。

## 已核实的现有契约

### 内置模板与端口 ID

| 模板 ID | 输入端口 ID（顺序） | 输出端口 ID（顺序） |
|---|---|---|
| `youdub.subtitles` | `video` | `video`, `source-subtitles`, `translated-subtitles` |
| `youdub.dubbing` | `video` | `video`, `audio` |
| `youdub.subtitles-dubbing` | `video` | `video`, `audio`, `source-subtitles`, `translated-subtitles` |
| `youdub.audio-subtitles` | `audio` | `source-subtitles`, `translated-subtitles` |
| `youdub.audio-dubbing` | `audio` | `audio` |

- `builtin_workflow_templates()` 返回顺序为：`youdub.subtitles`、`youdub.dubbing`、`youdub.subtitles-dubbing`、`youdub.audio-subtitles`、`youdub.audio-dubbing`。
- 5 个模板的所有节点当前均为 `autoContinue: true`，包括 `align`；模板默认直接连续执行。
- 只有 `youdub.subtitles-dubbing` 含 `align` 节点。节点固定为 `youdub.align@1.0.0`、提供方 `qwen`、模型 `Qwen3-ForcedAligner-0.6B-hf`、设备 `auto`、配置 `targetLanguage: zh`、`autoContinue: true`。
- `align` 的精确连线为：
  - `synthesize.speechAudio -> align.speechAudio`
  - `mix.dubbedTimeline -> align.dubbedTimeline`
  - `recognize.transcript -> align.transcript`
  - `translate.translation -> align.translation`
  - `align.alignedSubtitles -> export.alignedSubtitles`
- `youdub.dubbing` 不含 `align`，且导出配置为 `renderSubtitles: false`，因此不能替代规划中的 `full_dubbing` 模板；`youdub.subtitles-dubbing` 的 `align` 输出已接入 `export`。

### 静态校验

- 使用无供应商、全部模型未就绪的确定性节点目录时，5 个模板均返回 `valid=True`、`diagnostics=[]`，拓扑序与节点定义一致。
- 删除 `translate.translation -> align.translation` 后，校验返回 `valid=False`，唯一诊断是 `align` 节点缺少必填 `translation` 输入的 `MISSING_REQUIRED_INPUT`。

### `media.export/v1` 关闭烧录仍交付旁挂字幕

worker 测试以配音导出场景调用现有 `stage_worker.execute_spec()`：`hasDubbing=true`、`hasSubtitles=true`、`renderSubtitles=false`。它执行到实际的 `export.run()`，仅把最终 FFmpeg 渲染（`export.media.run_media`）、FFmpeg 路径和编码器探测替换为确定性桩。

核实结果为：

- 返回产物键恰为 `video`、`audio`、`sourceSubtitles`、`translatedSubtitles`。
- `video`、`audio` 和两个 SRT 旁挂文件均非空；原文 SRT 含 `Hello world`，译文 SRT 含 `你好世界`，导出音频字节与混音 WAV 一致。
- 渲染命令没有 `-vf` 或 `subtitles=`，即关闭了烧录但仍保留旁挂字幕。
- worker 的这一行为依赖调用方传入 `hasSubtitles=true`（现有 DAG 会因模板声明 SubRip 输出而得到该值）。未来调用方若在配音场景传 `hasSubtitles=false` 且关闭烧录，worker 会进入纯配音模式而不产出 SRT；P1/P3 必须保持该标志与交付需求一致。

## 定向测试结果

运行命令：

```powershell
PYTHONUTF8=1 .venv/Scripts/python -m pytest -p no:cacheprovider backend/tests/server/test_headless_baseline.py -q
```

结果：**6 passed in 0.61s**。

- `test_builtin_template_order_and_exact_input_output_ids`
- `test_builtin_templates_enable_automatic_continuation_for_every_node`
- `test_subtitles_dubbing_template_has_exact_align_node_and_wiring`
- `test_builtin_templates_validate_statically_without_ready_models`
- `test_validator_rejects_missing_translation_wiring_into_align`
- `test_worker_export_burn_off_keeps_dubbing_sidecars`

## 已记录的全量基线（由 lead 提供，本任务未重跑）

已有全量测试在本次 P0 前的结果为：**4 failed, 472 passed, 30 skipped, 1 warning, 8 errors in 188.92s**。

- 失败：`test_ffmpeg_resolution` 2 项、`test_resources_manager` GPU 探测 1 项、`test_v1_qwen_asr` 可选模型 1 项。
- 错误：ASR / export / mix 各 1 项，media 2 项，separate 3 项。
- 原有测试未修改；上述非绿色项仍存在，不能把本次 6 项定向通过表述为全量通过。

## 限制与尚未验证的真实输入

- 本次没有获得授权的样片、模型权重、翻译凭据或授权配音策略；未下载模型/样片，未调用任何外部服务，也未做声音克隆。
- 未实际运行 ASR、翻译、TTS、强制对齐、Demucs 或 FFmpeg；未测量耗时、显存或吞吐，未产出可播放成片。
- 仅验证关闭烧录时命令无字幕滤镜；开启路径、真实抽帧、中文字体、横竖屏换行、底部安全区和播放质量均未验收。
- 当前 `backend/app/server/__main__.py` 尚无 `--headless`、`--input-root`、`--output-root` 等专用模式参数；也尚无 v1 jobs API、队列、持久化作业状态、路径隔离、快照、发布清单或交付核验。这些属于后续 P1–P4，不是本次 P0 的成功项。
- 现有模板仍是原始默认值：`youdub.subtitles` 与 `youdub.subtitles-dubbing` 默认开启烧录，`youdub.dubbing` 缺少对齐且不输出字幕。模式化参数、双语字幕与发布门禁仍待后续阶段实现和真实验收。

结论：P0 已把**静态模板/端口/对齐连线/自动继续**及**无烧录时配音 worker 仍产出旁挂字幕**固化为 6 个无需 UI 或模型的绿色表征测试；真实样片、模型、外部调用和媒体质量验收明确仍缺失，已有全量基线仍有上述失败与错误。
