# YouDub 无前端视频处理模块改造规划

版本：评审稿 1.0 ｜ 2026-12-29 ｜ 已选：HTTP API + 字幕、配音双模式。以下接口、限制和默认值均为拟议设计，不代表现有功能已上线。

## 1. 边界与方案选择

上游负责 YouTube 数据、打分、筛选、授权下载和调度；下载到临时文件，关闭并改名后方可提交。YouDub 仅接收本机已完成的视频，负责处理、质量校验和交付。下游只消费成功清单。一个视频要两版就提交两项任务，分配不同输出目录，不在首版共享中间缓存。

采用常驻 FastAPI，复用现有任务引擎，调用方无需 Python 环境或理解节点图。CLI 适合单次脚本但不便持续查询和统一限流；SDK 会耦合上游依赖和 Python 版本，首版均不提供。保留桌面源码和旧接口；自动化实例独用配置、数据库及工作区，不启动 Electron、Node、静态前端或浏览器。首版同机、单服务进程、单活跃视频；不做远程路径、目录扫描、上传发布、分布式调度或人工校对 UI。

```text
采集器 → POST jobs → 校验/去重 → 持久队列 → 模板绑定 → 现有 DAG
   ↑                                                    ↓
   └──── GET jobs/{id} ← 成功清单 ← 原子交付 ← 媒体和字幕核验
```

## 2. 源码基线与改造点

|现有位置|已核实行为|改造决策|
|---|---|---|
|`backend/app/server/__main__.py`、`api.py:146–235,604–657`|可独立启动；现有 POST /api/tasks 要求 graphDocument，支持上传；令牌可选|新增显式 headless 启动模式及版本化路由，复用服务生命周期，不让上游拼图或重复上传|
|`backend/app/server/workflows.py:1180–1326`|已有 `builtin_workflow_templates()` 和三种视频图|按 ID 取内置原版、深复制、替换白名单参数并校验；不依赖用户保存的模板|
|`backend/app/server/dag.py:214–243,314–330,1626–1652`|start_task 接收 uploaded_files；输入先硬链接再回退复制；未匹配字幕可强制暂停|用服务生成的 task_id，绑定 `uploaded_files={"video": snapshot}`；自动化层处理暂停，不改桌面审核语义|
|`backend/app/v1/export.py:322–439`|导出检查译文语言；默认选择译文或原文单轨烧录；配音导出 audio 是混音|补双语合成；沿用 `stage_worker.py:347–379` 已有的 hasSubtitles 与 renderSubtitles 分工。当前 prepared_cues 只传起止和文本，双语路径需额外保留段映射。混音明确命名，不误报为干声|
|`backend/app/server/db.py`、`settings.py`、`resources.py`|已有数据库、设置和资源管理入口|复用持久化和资源检查，在独立表管理外部作业、尝试和交付，不另建媒体引擎|

## 3. 两种模式的处理约定

|请求 profile|内置模板|处理与音轨|
|---|---|---|
|`subtitles_only`|`youdub.subtitles`|准备媒体 → ASR → 翻译 → 导出。沿用原声和识别时间轴；跳过分离、TTS、配音强制对齐。关闭烧录时仍输出视频与字幕。|
|`full_dubbing`|`youdub.subtitles-dubbing`|准备 → 分离 → ASR → 翻译 → 参考音频 → TTS → 保留背景混音 → 强制对齐 → 导出。按图依赖执行，不强制串行独立节点。|

不要选 `youdub.dubbing` 代替第二种：它默认关闭字幕且缺少上述对齐节点。即使不烧录，配音版也要完成时间轴对齐。默认源语言 auto、目标 zh-CN 映射内部 zh，首版保证英语到简中，其他语种按模型支持列表校验。模板现用源声克隆，配音配置仅为已获授权素材启用，未配置授权策略时拒绝配音，不自动换声。模型及供应商由服务端配置，提交时记录脱敏配置和模板版本。

**字幕规则**：原文 SRT 保留源时间轴。译文 SRT 在纯字幕版用源时间，在配音版用对齐结果。双语按稳定段 ID 关联，译文在上、原文在下，使用译文时间；如切分后失去映射，先从对齐阶段保留段 ID，分片按同源段合并到首尾时间，禁止按行号硬拼。无匹配则失败。`bilingual` 决定是否附加双语文件及优先烧录双语；`burn_in=false` 不影响旁挂交付。中文字体、横竖屏换行和底部安全区用样片验收。

## 4. 上游接口契约（拟议 v1）

仅监听 `127.0.0.1:8765`。专用模式必须配置 `YOUDUB_AUTH_TOKEN`，只接受 Authorization Bearer；禁用查询串令牌，除健康探针外只开放版本化业务接口，防止通过旧接口绕过队列。桌面模式不挂载本地路径接口。

```http
POST /api/v1/jobs HTTP/1.1
Authorization: Bearer <token>
Idempotency-Key: yt-abc123-zh-full-v1
Content-Type: application/json

{
  "video_id": "abc123",
  "input_path": "D:/videos/downloads/abc123.mp4",
  "output_dir": "D:/videos/finished/abc123/full-v1",
  "profile": "full_dubbing",
  "source_language": "auto",
  "target_language": "zh-CN",
  "subtitle": {"bilingual": true, "burn_in": true}
}
```

前四字段必填，后四项语言及布尔设置默认如示例；拒绝未知字段。纯字幕只需切换 profile、输出目录、幂等键。video_id 仅作关联，不参与路径拼接。output_dir 就是最终目录，父目录可创建，叶目录须不存在。

|调用|返回与行为|
|---|---|
|`POST /api/v1/jobs`|202 `{"job_id":"j_01","status":"queued"}`；相同键和规范化请求返回 200 原作业，不重新执行；同键异参 409。上游更换源文件必须换键和目录。|
|`GET /api/v1/jobs/{id}`|200，含状态、profile、video_id、attempt、stage、可空 progress、时间、错误或结果；建议每 5 秒轮询，断联后按原键重提找回 ID。|
|`POST /api/v1/jobs/{id}/cancel`|202，排队直接取消，运行中调用现有取消逻辑并等待退出；发布临界区或已成功返回 409。|
|`POST /api/v1/jobs/{id}/retry`|仅可重试失败项，202，同 job_id、attempt 加一；并发重试仅一次成功。变更参数需新作业。|
|`GET /api/v1/ready?profile=subtitles_only`|200 或 503，报告所选模式缺失资源，不输出密钥。存活探针沿用 `/api/health`。|

```json
{"job_id":"j_01","video_id":"abc123","profile":"full_dubbing","status":"succeeded","attempt":1,"stage":"published","progress":1,"result":{"output_dir":"D:/videos/finished/abc123/full-v1","manifest":"result.json"},"error":null}
```

同步错误：401 未认证、403 路径越界、404 作业不存在、409 参数或目标冲突、422 参数或输入非法、429 队列已满、503 服务未就绪。异步失败例如 `{"status":"failed","error":{"code":"ALIGNMENT_FAILED","stage":"align","retryable":false,"message":"无法关联字幕段"}}`；不返回堆栈、令牌或私有配置。

## 5. 文件和交付协议

- 分离输入根 `D:/videos/downloads`、私有工作根 `D:/YouDub/data`、输出根 `D:/videos/finished`。只允许本地绝对路径，拒绝越界、UNC、设备路径、符号链接和 Windows junction；校验已有祖先，复制和发布前再检查。限制服务账户权限。首版验收 MP4；FFprobe 检查有效视频、音频流和正时长。
- 上游在终态前不得变更或删除输入。受理时记录大小和修改时间；执行时复核并流式复制到私有快照，复制前后检查一致性并记录 SHA-256。硬链接只在私有工作区内使用。磁盘不足或源变化明确失败，不删除源文件。
- 通过 DAG 产物登记表按端口解析，不扫描猜测文件名。输出父目录下建立 `.partial-<job_id>-<attempt>`，复制并校验后最后写清单，再同卷无覆盖改名发布；完成后方可置 succeeded。跨盘从工作区复制到目标盘暂存，不能跨盘直接改名。目标已存在不得覆盖。

```text
D:/videos/finished/abc123/full-v1/
  final.mp4          必交付，可播放，包含音视频流
  original.srt       必交付，UTF-8
  translated.srt     必交付，UTF-8
  bilingual.srt      bilingual=true 时交付
  mixed.wav          仅配音版，包含背景，不是纯人声
  metadata.json      video_id、源指纹、语言、时长、模板和模型版本
  result.json        schema_version、job_id、attempt、状态、文件相对路径/字节数/SHA-256、警告
```

清单不计算自身哈希。交付前 FFprobe 核验成片、音视频与源时长偏差初始阈值 500 ms；校验字幕非空、条目起止有效、起点非递减、末尾不超过视频时长加 500 ms，配音译文覆盖全部有效段。质量不合格不发布。仅以最终目录有效清单为消费依据。

## 6. 无人值守与故障恢复

状态 `queued → running → publishing → succeeded`，异常转 `failed`，取消经 `cancelling → cancelled`。内部 DAG 完成不等于交付成功。独立 jobs 表存请求摘要、唯一幂等键、规范化目标占用、状态、配置快照、时间及错误；attempts 表关联内部 task_id 和已验证产物。事务内去重、占位、入队，Windows 目录比较忽略大小写。失败占位保留供重试，新版本须换目录。

1. 单实例锁 + 单消费者 FIFO，默认最多等待 20 项；事务领取任务，服务重启恢复 queued。禁止多个 Uvicorn worker 同时消费。首版不引入 Redis、Celery。单作业仍可能有并行节点，实测显存峰值后必要时串行 GPU 阶段。
2. 所有节点 autoContinue；检测 paused/awaiting_review 时终止内部任务并记录 REVIEW_REQUIRED 和节点，不伪造审批、不无限等待。无语音、缺密钥、无法匹配、显存不足均明确报错，不自动降级成另一模式。
3. 翻译服务 429/超时/5xx 在调用层最多额外重试两次，退避 5/20 秒，尊重 Retry-After；检查现有客户端避免叠加重试。默认作业执行上限 6 小时，超时取消子进程，确认资源释放再调下一项。
4. 重启先核对已发布清单及哈希，匹配则补记成功；已完成计算但交付失败，只重试交付。中断计算先排除残留 worker，标记 INTERRUPTED，可显式重试并以新 task_id 重跑。首版不承诺任意节点断点续算，避免重复计费。失效暂存只清理本服务拥有的目录。
5. 每条日志带 job_id、task_id、stage、attempt 和耗时；统计队列深度、失败原因、处理耗时/视频时长、显存峰值。默认成功工作文件保留 24 小时，失败保留 7 天；不清理输入、最终交付和幂等记录。

### 6.1 跨模块约定与验收用例（建议默认值）

|场景|契约与验证方法|
|---|---|
|排队后切换模型或轮换密钥|提交时冻结完整图、语言、模型版本、供应商、端点与处理参数，所有尝试读取同一快照。仅保存凭据引用，每次执行从同一供应商配置取最新密钥并重新检查授权。切换默认模型不影响旧任务；旧版本不可用则报 CONFIG_UNAVAILABLE，不静默切换。|
|取消与发布并发|暂存与核验在 running 完成。取消和发布以数据库条件更新竞争同一个 running 状态，分别转 cancelling 或 publishing；事务提交后才回复。取消先赢则 202，禁止改名，重启继续取消；发布先赢则取消返回 409。只有 publishing 可改名。模拟改名后断电，按 job_id、attempt 和哈希核对最终清单，匹配则补记成功；未改名则恢复交付，冲突目录不覆盖。|
|失败后清理与重试|可重试失败返回 retry_until（本次失败后 7 天，UTC）。上游须保留原文件至成功、取消、不可重试失败或窗口到期，已接受重试则继续保留到下一终态。清理跳过在途作业。窗口内优先复用已验证产物，其次快照；尚未完成快照才复核原文件。交付重试缺失产物报 ARTIFACT_MISSING，不自动重算。到期重试返回 410 RETRY_EXPIRED，需新键和新目录。|
|根目录误配置|专用模式必须显式指定 --input-root、--output-root、--data-dir，无默认磁盘授权。三根规范化后须两两不相同且互不嵌套，配置目录也不得位于输入或输出树中。缺参、重叠或重定向时启动失败，测试大小写和 junction 别名。|
|单语烧录|burn_in=true 且 bilingual=false 时只烧译文；两项为 true 时只烧双语；burn_in=false 时画面不添加文字。所有组合保留原文和译文旁挂文件，只有 bilingual=true 额外输出双语文件。两种模式分别抽帧核对。|

## 7. 实施顺序与验收门槛

下列新增文件均为建议路径，相对于 `backend/app/server/`；测试放 `backend/tests/server/`。每阶段先写失败用例，再实现并回归，分阶段提交。

|阶段|实施内容|独立验收|
|---|---|---|
|P0 基线|检查 `__main__.py`、`api.py`、`settings.py`、`resources.py`；准备授权英语短片和模型，记录原始两图输出端口、依赖、耗时、显存；补 `test_headless_baseline.py`|不启动桌面能加载两图；确认实际字幕、混音输出及关闭烧录时的行为|
|P1 模板适配|新增 `job_profiles.py`：`build_graph(request, settings)`；深复制并校验两图，语言参数同步到识别、翻译、TTS、对齐、导出；`test_job_profiles.py`|两图均过现有校验；纯字幕不依赖 TTS，配音含 align；连续不同语言不污染模板|
|P2 受理和调度|新增 `jobs_api.py`、`job_store.py`、`job_runner.py`、`job_paths.py`；在 `api.py` 生命周期注册，`db.py` 加迁移；`test_jobs_api.py`、`test_job_runner.py`|并发同键只启动一次；越界、同目录冲突、取消、暂停、重启、队满均可预测；旧桌面接口回归通过|
|P3 字幕与交付|检查 `stage_worker.py`、`dag.py` 到 `../v1/export.py` 的参数传递，新增 `../v1/bilingual.py` 和 `job_publish.py`；`test_job_publish.py`、`test_bilingual.py`|两种模式 × 双语开关 × 烧录开关共 8 组；跨盘、中文空格路径、磁盘满和发布前后崩溃不产生假成功|
|P4 部署联调|新增 `docs/headless-api.md`、`scripts/smoke_headless.py` 和无密钥配置示例；与上游联调提交、轮询、取件、重复提交|真实短片两版均可播放；连续 10 项无串片或遗留暂停；服务重启可查；字幕版原声、配音版背景、口播同步和双语可读性人工抽检|

## 8. 部署与上线

沿用项目 Python、PyTorch 和模型运行环境，安装阶段准备 FFmpeg/FFprobe、字幕滤镜和中文字体。复用设置存储；补无界面的配置导入和资源预检，不假定前端已初始化。按模式检查 ASR、翻译供应商凭据；仅配音检查分离、参考音频、TTS 和强制对齐资源。外部翻译会发送转写文本，部署前确认数据许可。密钥用服务环境或已有安全存储注入。

拟议启动命令（`--headless`、`--input-root`、`--output-root` 为新增参数，尚不可用）：

```powershell
cd backend
python -m app.server --headless --host 127.0.0.1 --port 8765 --config-dir D:/YouDub/config --data-dir D:/YouDub/data --input-root D:/videos/downloads --output-root D:/videos/finished
```

从仓库根目录执行 `python -m pytest backend/tests/server -q`，再执行 `python -m pytest backend/tests -q`。单元测试模拟模型与外部调用；真实 GPU 样片另跑，记录模型版本与耗时，不以 mock 代替质量验收。故障注入覆盖无音轨、无语音、译文缺段、凭据错误、网络超时、取消、显存不足和磁盘不足。

上线顺序：先纯字幕单片，再配音单片，再小批量；确认容量和费用后开放定时采集。回滚先停止上游提交，排空或取消在途任务，备份专用数据库和清单，关闭 headless 实例；桌面模式继续使用原配置，不需恢复前端代码。硬件吞吐、模型下载量和每分钟成本以 P0 实测为准。
