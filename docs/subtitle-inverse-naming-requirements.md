# 字幕补配：反命名 toggle 与平铺导入 需求契约

> 状态：已由用户明确决策。适用 HEAD `7611850` (tag v2.6.74)。

## 一、需求 1：反命名 toggle

### 语义（用户已确认）
- **关闭（默认）= 现状**：以音频名为准，字幕文件改名跟随音频名。
- **打开 = 反命名**：以字幕名为准，**音频文件改名为字幕名**。
- 形态：toggle 开关，不是 radiogroup。

### 关键事实：数据层已实现，缺的只是 UI 暴露
- `buildSubtitlePairTargets()` 已按 `subtitleOptions.value.namingStrategy` 决定 `targetBase`：
  - `'audio'`（默认）→ `targetBase = audioBase` → 音频名不变，字幕跟随音频。
  - `'subtitle'` → `targetBase = subtitleBase` → **音频被改名为字幕名**，即反命名。
- 现有实现位置：
  - `frontend/src/components/subtitle-import/SubtitleImportWorkbench.vue` — `buildSubtitlePairTargets`（约 1821 行）
  - `frontend/src/views/Library.vue` — `buildSubtitlePairTargets`（约 17789 行）
- **缺陷**：命名策略控件只存在于 `SubtitleConfigRail.vue` 的 `mode==='settings'` 分支（约 98–117 行，radiogroup「同名依据」）。
- **实测证据**：`mode==='pairing'` 分支（约 379–535 行）内 `namingStrategy|namingOptions|同名依据` 出现次数 = **0**；settings 分支 = 6。
- 因此用户在「筛选与配对」标签页操作时看不到、也无法切换该策略。

### 验收口径
1. `pairing` 分支出现反命名 toggle，文案明确「反命名」并附简短说明。
2. 复用既有 `ctx.setSubtitleOption('namingStrategy', value)` 与 `ctx.subtitleOptions.namingStrategy`，**不得引入第二套状态**。
3. 打开 = `'subtitle'`，关闭 = `'audio'`；默认 `'audio'`（保持现状）。
4. 持久化 key `kikoeru.ui.subtitleImport.workbenchOptions` 不变。
5. 两条配对路径均可见：`/subtitle-import` 页与 `Library.vue` 内嵌工作台（两者 `subtitleConfigCtx` 已含 `subtitleOptions` 与 `setSubtitleOption`，需确认 pairing 面板实际消费）。

## 二、需求 2：导入目标目录可选（sub 文件夹 / 音频根目录平铺）

### 现状
- `backend/app/core/linked_subtitle_import_service.py` `_publish_workbench_to_target`（约 1145–1213 行）：
  - 目标目录硬编码 `os.path.join(target_folder, "subtitles")`（约 1181 行）。
  - 发布方式为 `copytree` → `os.replace` **整目录替换**（先把旧目录 `os.replace` 到 `backup_dir`，再替换）。
  - 群晖分支用 `replace_remote_directory_with_local`，同样是整目录替换。
- `_notify_index_after_subtitle_publish`（约 1215–1243 行）只对传入目录做 `replace_subtree`。
- `finalize_manual_match_task`（约 1320–1382 行）校验 `expected_count = _count_local_subtitle_files(subtitle_dir)`。

### 核心风险（必须防住）
把目标改成作品根目录并复用现有逻辑，`os.replace` 会**替换整个作品文件夹 → 音频全部丢失**。

### 验收口径
1. **默认行为不变**：不传平铺参数时，仍发布到 `作品目录/subtitles`，整目录替换语义与现状一致。
2. **平铺模式**：字幕逐文件写入作品根目录，**绝不**对作品根目录执行 `os.replace`/`copytree` 整目录替换。
3. 平铺时**不得覆盖或删除音频**；目标位置已存在同名文件时，跳过或报错并在结果中记录，禁止静默覆盖音频。
4. 平铺时索引通知需覆盖作品根目录（字幕条目落在根目录），不能只扫 `subtitles`。
5. 平铺时结果校验只统计本次发布的字幕文件，不得把根目录音频计入 `expected_count`。
6. 建议实现为显式模式参数（如 `publish_mode='subdir'|'flat'`，默认 `'subdir'`）并从 `finalize_manual_match_task` 透传。

### 用户补充
重名在平铺下几乎不会发生（因为要经过命名/反命名），且「字幕文件与音频文件即便重名也没事」——**但前提是不得破坏音频**，故验收口径 3 仍保留。

## 三、验证环境与基线（实测）

### 后端
```powershell
cd D:/program/prekikoeru/kikoerumanager-sync
$env:PYTHONPATH='D:/program/prekikoeru/kikoerumanager-sync/backend'
$env:KIKOERUMANAGER_TEST_DATABASE_URL='postgresql+psycopg://kikoerumanager@127.0.0.1:15432/kikoerumanager_test?sslmode=disable'
python -m pytest backend/tests/test_linked_subtitle_import_service.py -q
```
- 测试库为项目自带 PostgreSQL：二进制 `kikoerumanager-v2.4.49-windows-noconsole/tools/postgres/pgsql/bin/postgres.exe`，数据目录 `D:/program/prekikoeru/.pg-test-data`，端口 `15432`，角色 `kikoerumanager`，空密码。
- 注：`10.10.10.10:5555` 是 KikoeruManager **Web 服务**，不是数据库。

### 既有基线（改动前实测）
- `test_linked_subtitle_import_service.py`：**46 passed / 1 failed**
- 既有失败用例：`test_refresh_pending_preview_candidates_force_requeries_existing_candidates`，在工作区零改动时即失败，**与本次需求无关**，不得为通过而修改该测试。

### 前端
```powershell
cd D:/program/prekikoeru/kikoerumanager-sync/frontend
npm test -- --run
node --max-old-space-size=4096 ./node_modules/vite/bin/vite.js build
```
- vitest 配置：`vitest.config.js`，已存在 21 个 `*.test.js`。

### 代码导航
- GitNexus 仓库名 `KikoeruManager`，索引已与 HEAD `7611850` 对齐。
- `Library.vue`（0.87MB）需 `GITNEXUS_MAX_FILE_SIZE=8192` + `analyze --force` 才入图，当前已入图。

## 四、影响面（GitNexus 实测）
- `_wait_for_published_subtitles`：upstream impact **HIGH**，2 条执行流（`rj_subtitle_manual_complete`、`execute_pending_import`）。
- `finalize_manual_match_task`：upstream impact **LOW**，1 条执行流（`rj_subtitle_manual_complete`）。
- `buildSubtitlePairTargets`：两处实现，各 2 个直接调用者。

## 五、非目标
- 不部署、不发布。
- 不改 `rename_service.py`、`library_manager.py` 的既有对外方法签名。
- 不修改既有失败测试使其变绿。
