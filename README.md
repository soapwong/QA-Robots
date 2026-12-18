# QABot — 只读研发问答与排障数字人框架

基于 **Claude Code 只读沙箱（`dontAsk` 权限模型）** + **可插拔 IM / SQL / Domain Pack 架构** 构建的团队研发问答与线上排障助手。

你可以把它接入钉钉（`dws`）、飞书、企微、Slack 或任何 Webhook，让机器人**只读**检索团队代码仓库、知识库、排障手册与数据库，在群聊或单聊中直接给出有依据的排查结论——同时通过多层隔离护栏确保绝不越权写库、改代码或泄露密钥。

## 架构概览

```mermaid
flowchart TD
    IM["IM 渠道 (DingTalk dws / Webhook / 自定义 IMAdapter)"] --> Bridge["bridge.py 核心引擎<br/>白名单 · 真人冷却 · 防抖 · 多轮续接"]
    Bridge --> FT{"FastTrack 直通车命中?"}
    FT -- 是 --> Guard["0ms 输出脱敏护栏"]
    FT -- 否 --> Sandbox["Claude Code 只读沙箱 (dontAsk)<br/>settings.qabot.json"]
    Sandbox --> Tools["受限只读工具集"]
    Tools --> gitq["tools/gitq (只读 Git 查询)"]
    Tools --> sqlq["tools/sqlq / sqlx (词法校验 + EXPLAIN + 限流熔断)"]
    Tools --> ext["readonly_cli (声明式只读 CLI)"]
    sqlq --> Drivers["SQL Drivers: mysql-login-path / mysql-dsn / command"]
    Sandbox --> Verifier["可选独立 Verifier 交叉核验"]
    Verifier --> Guard
    Guard --> Reply["回发文本 / 导出附件"]
    Guard --> Post["PostAction 异步受控草稿 (仅预填不提交)"]
```

## 核心特性

1. **多层硬隔离只读沙箱**
   - `tools/gen_settings.py` 编译 `defaultMode: "dontAsk"` 权限文件：只放行 `bot-workspace/`（`repos/`, `kb/`, `skills/`）、`gitq`、`sqlq`/`sqlx` 与声明式 `readonly_cli`。
   - 明确封堵 `Edit`、`Write`、`WebFetch`、`WebSearch`、裸 `git`、`mysql`、`python`、`curl`、`ssh`、`sleep` 及 `~/.ssh`、`~/.aws`、`.env` 等敏感路径。
2. **可插拔 SQL 只读守护器（`tools/sqlq` & `tools/sqlx`）**
   - 单遍词法扫描（防注释、多语句、未闭合引号、跨库 `db.table` 绕过、系统库拦截、`SHOW` 白名单）。
   - 执行前强制 `EXPLAIN` 预检拦截全表扫描，配合文件串行锁、5 分钟滑窗限流、单任务额度预算、慢查询自动熔断与 JSONL 审计日志。
   - 支持 `mysql-login-path`、`mysql-dsn` 与通用 `command` 驱动（可零改动对接任何内部数据库网关 CLI）。
   - `sqlx` 支持按游标列分批安全导出 `.xlsx` / `.csv` 并自动作为会话附件回传。
3. **IM 渠道抽象（`bridge/im/`）**
   - 内置 `DingTalkDwsAdapter`（基于公开 `dws` CLI，支持群聊、单聊、多 profile、引用回复、图片下载预识别、附件回传）与 `WebhookAdapter` 参考实现。
   - 支持通过 `im.adapter: "my_pkg.my_im:CustomAdapter"` 动态挂载飞书、企微或 Slack 适配器。
4. **Domain Pack 业务外置扩展（`bridge/domain.py` & `bridge/hooks/`）**
   - 通过 `QABOT_DOMAIN_DIR` 挂载私有业务包：配置领域提示词范围、`FastTrackPlugin` 秒回直通车与 `PostActionPlugin` 答后受控草稿，开源核心与私有业务彻底解耦。
5. **生产级群/单聊治理与告警巡检**
   - 群/单聊白名单（Fail-Closed）、单聊智能意图过滤（`PERSONAL` vs `BUSINESS`）、真人接管 600s 自动静默冷却、热暂停（`pause`/`resume`）、提示词指纹失效自动开新会话（避免 `--resume` 复读旧错答案）、`SIGUSR1` 平滑重启与中断任务恢复。
   - 内置 `bridge/alert_watcher.py`：按日拉取告警群消息、堆栈指纹归一化去重、实时问答忙时自动退避、调用只读沙箱分析根因并发送 Webhook 汇总。

---

## 10 分钟本地快速上手（无需 IM，纯 CLI 体验）

### 1. 准备环境
- **运行环境**：需在 **POSIX** 系统（Linux / macOS，或 Windows 下的 **WSL2**）中运行；因服务端与守护脚本依赖 `fcntl`、`SIGUSR1` 及 Bash 脚本 `scripts/qabot`，暂不支持原生 Windows 直接运行
- Python >= 3.10
- 已安装并配置好 [Claude Code CLI](https://docs.anthropic.com/en/docs/claude-code)（`claude` 命令可用）
- 可选：`openpyxl`（用于 `sqlx` 导出 `.xlsx`，`pip install -e ".[export]"`）

### 2. 初始化配置

```bash
cp .env.example .env
chmod 600 .env
# 编辑 .env 填入你的 ANTHROPIC_BASE_URL 与 ANTHROPIC_AUTH_TOKEN

cp config.example.json config.json
cp bot-workspace/CLAUDE.md.example bot-workspace/CLAUDE.md
```

### 3. 接入一个本地只读代码仓库（可选）

将你的代码仓库放到任意工作目录，然后在 `config.json` 中配置 `source_repos_root` 和 `repos`：

```json
{
  "source_repos_root": "/path/to/your/workspace",
  "repos": ["sample-service"]
}
```

运行同步与权限生成：

```bash
./scripts/qabot sync
./scripts/qabot gen-settings
./scripts/qabot doctor
```

### 4. 本地提问验证

```bash
./scripts/qabot ask "请用 gitq 查看 sample-service 最近 5 条提交记录"
```

---

## 接入钉钉（`dingtalk_dws`）或自定义 IM

1. 确保本机已安装并登录 `dws` CLI（或自行实现 `bridge.im.base.IMAdapter`）。
2. 在 `config.json` 中填写 `allowed_groups`（群会话 ID -> 群名称）以及可选的 `direct_chat_mode: "allowlist"` 和 `allowed_direct_users`。
3. 常用服务管理命令：

```bash
./scripts/qabot start          # 启动监听与定时告警巡检
./scripts/qabot start --paused # 仅监听/巡检，暂停自动回复
./scripts/qabot pause          # 运行中热暂停自动回复
./scripts/qabot resume         # 即时恢复自动回复
./scripts/qabot reload         # 平滑重启
./scripts/qabot status         # 查看运行状态
./scripts/qabot stop           # 停止服务
```

## 扩展指南

- **挂载私有业务包**：参考 [examples/sample-domain-pack](examples/sample-domain-pack/README.md)。
- **接入自定义 SQL 网关**：在 `config.json -> sql_instances` 中配置 `"driver": "command"`，将 `{instance}`、`{schema}`、`{sql}` 映射到你的只读网关 CLI（输出需为 JSON 行数组或 `{"ok": true, "data": [...]}`）。
- **接入自定义 IM**：继承 `bridge.im.IMAdapter`（可参考 [bridge/im/webhook_example.py](bridge/im/webhook_example.py)），并在 `config.json -> im.adapter` 中指定 `"your_module:YourAdapter"`。

## License

[MIT](LICENSE)
