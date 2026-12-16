# Sample Domain Pack（私有业务领域包挂载示例）

通过 `QABOT_DOMAIN_DIR` 环境变量或 `config.json -> domain_dir`，你可以把团队内部的业务规则、专用直通车（FastTrack）和答后受控预填动作（PostAction）全部放到**独立私有仓库或本地目录**中，完全不修改开源核心代码即可升级主引擎。

## 目录结构

```text
my-domain-pack/
├── domain.json                # 业务范围描述、单聊过滤规则与示例
├── readonly-cli.json          # 外部只读 CLI 片段参考（合并到 config.json）
├── fast_tracks/               # 确定性高频直通车插件（可选）
│   └── sample_lookup.py
└── post_actions/              # 答后受控动作插件（可选，严禁自动执行写操作）
    └── sample_draft.py
```

## 启用方式

1. 复制或参考本目录建立私有领域包，如 `~/my-domain-pack`。
2. 在 `config.json` 中设置：
   ```json
   {
     "domain_dir": "~/my-domain-pack",
     "fast_track_enabled": true,
     "post_actions": {
       "sample_draft": {
         "enabled": true,
         "cooldown_sec": 300,
         "max_per_hour": 10
       }
     }
   }
   ```
3. 如需接入企业内部数据库网关 CLI（如自研 DMS 查询命令），在 `config.json` 中使用 `command` SQL 驱动：
   ```json
   {
     "sql_disabled": false,
     "sql_allowed_schemas": ["order_db"],
     "sql_instances": {
       "prod": {
         "driver": "command",
         "command": ["my-dms-cli", "--instance", "{instance}", "--schema", "{schema}", "--sql", "{sql}"],
         "instance": "prod-readonly"
       }
     }
   }
   ```
4. 如需允许只读沙箱调用只读 CLI（如 `kubectl get`、`gh issue view`），将对应配置写入 `config.json -> readonly_cli`，再执行 `./scripts/qabot gen-settings`。
