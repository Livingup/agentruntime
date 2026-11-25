# Skill 模块

Skill 发现、元数据管理与内置 Skill 安装。扫描用户配置的 Skill 仓库目录，解析各子目录 `SKILL.md` YAML frontmatter，提供 REST 读路径和应用层分组能力。

Skill 遵循 Agent Skills Open Standard；每个 Skill 是文件系统上的一个目录，最小结构为 `skill-name/SKILL.md`。

---

## 关键边界

- 本模块不再提供 OS/system CLI；不要恢复 `spread-ai skill ...` 或 `skill_cli_adapter.py`。
- Runtime 随 release 携带内置 `spread-ai-config-management` Skill，后端通过 `BuiltinSkillInstaller` 幂等安装/跳过到用户配置的 Skill 仓库目录。
- 内置 Skill 目录若不存在则安装；同名目录已存在时直接跳过，不读取、写入或复制 `manifest.json`，不自动更新、不覆盖用户目录；目标路径存在但不是目录时只返回冲突诊断。
- 安装触发点：无注入的 SkillFactory 在创建时安装；宿主组合根只组装网关，在 lifespan 中 `await aopen()` 完成首次安装和扫描后才服务请求。设置提交后以及 list/get 兜底读路径仍检查安装，首次安装或保存设置后必须刷新索引。
- 根目录设置用 `sqlite_engine` 读取本机 `skill_settings.db`。Runtime 查询 Skill 索引时，`file_io.iter_dir` 枚举所选根下的一级目录，`stat` 查询候选文件状态，`read_decoded` 读取 `SKILL.md`；Skill 只筛选、解析和索引结果。按 ID 查索引不访问文件。切换设置库目录不搬库；无绑定的业务定义只取根路径。旧同步索引和内置安装仍有直接文件操作，不能据此认定 Skill 已全部迁完。
- `POST /api/skills/refresh` 只保留内部/诊断兜底；公共配置管理脚本不依赖它。
- Skill 元数据对公共管理脚本只读：允许 list/get，不提供 refresh/settings/group/content 写入入口。

---

## REST API

| 能力 | REST API | 说明 |
|---|---|---|
| Skill 摘要列表 | `GET /api/skills?summary=true` | 返回 `skill_id/name/description/group/metadata`，供脚本低噪声查询 |
| Skill 兼容完整列表 | `GET /api/skills` | 返回完整元数据、目录路径和分组，供现有前端使用 |
| Skill 详情 | `GET /api/skills/{skill_id}` | 返回指定 Skill 元数据详情 |
| 内置 Skill 安装诊断 | `GET /api/skills/builtin-installation` | 幂等检查/安装内置 Skill 并返回状态 |
| Skill 设置 | `GET/PUT /api/skills/settings` | 保存用户 Skill 仓库目录；保存后自动安装内置 Skill 并刷新 |
| 内部刷新 | `POST /api/skills/refresh` | 内部/诊断兜底，非公共脚本工作流 |

---

## 内置配置管理 Skill

内置源目录：`builtin-skills/spread-ai-config-management/`。release 打包时由 `scripts/build_desktop_runtime.py` 作为 PyInstaller data 放入 sidecar，运行时解析顺序为：

1. `SPREAD_AI_BUILTIN_SKILLS_DIR` 显式覆盖。
2. PyInstaller `_MEIPASS/builtin-skills`。
3. 源码仓库根 `builtin-skills`。
4. 包内 `agent_runtime/builtin_skills` 兜底。

**维护顺序：仓库发布源 → 验证 → 用户指定的本地安装副本。** `builtin-skills/spread-ai-config-management/` 是手册、参考、脚本、示例和 schema 的唯一发布源，不是草稿。不要只改 `skills_dir` 下的副本。若两边已分叉，先逐文件比对，把应发布的本地改进与仓库已有变更合回发布源，再在仓库修改并验证；严禁拿旧包直接盖新版。

验证 frontmatter、文档链接、示例和 CLI 契约，以及从空目录安装/已有目录跳过。只在用户明确指定目标并授权时，按发布源文件清单同步安装副本；保留目标私有文件和安装元数据，逐文件核对内容哈希。此维护操作不是运行时自动升级，不改变已存在目录不覆盖的规则。

内置 Skill 脚本只作为本机 Runtime REST client，不直接写 PG/YAML/SQLite，不绕过 Runtime auth/cache/reconcile/领域校验。

---

## DDD 分层结构

```
src/agent_runtime/skill/
├── __init__.py
├── builtin_skill_installer.py              # 内置 Skill 幂等安装/跳过
├── skill_config.py                         # 模块配置 dataclass
├── skill_definition.py                     # 领域实体（聚合根）
├── skill_repository.py                     # 仓储接口（Protocol）
├── skill_service.py                        # 领域服务
├── infrastructure/
│   ├── __init__.py
│   ├── filesystem_skill_repository.py      # 仓储实现：文件系统扫描 + 自动刷新 + SKILL.md 解析
│   └── skill_group_store.py                # 应用层分组存储
├── north_gateway/
│   ├── __init__.py
│   ├── skill_contracts.py                  # 北向网关契约（SkillGateway Protocol + DTO）
│   ├── skill_gateway_impl.py               # 网关实现
│   └── skill_rest_adapter.py               # REST 适配器：/api/skills
└── skill_factory.py                        # 工厂：组装依赖并安装内置 Skill
```

### SKILL.md frontmatter 字段

| 字段 | 必填 | 类型 | 说明 |
|---|---|---|---|
| `name` | ✅ | string | 稳定 Skill ID，来自 frontmatter；字符规则与文件目录名一致，物理目录名只是承载路径 |
| `description` | ✅ | string | 做什么、何时使用 |
| `license` | | string | 许可证 |
| `compatibility` | | string | 环境/依赖要求 |
| `metadata` | | map | 字符串到字符串映射；友好展示名可放 `metadata.display-name` |
| `allowed-tools` | | string | 空格分隔的工具列表（实验性） |

重复 `name` 在同一仓库内按扫描顺序保留首个有效 Skill 并跳过后续重复项。
