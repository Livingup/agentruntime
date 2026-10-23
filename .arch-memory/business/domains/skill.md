# Skill 资产 skill

## 边界
- 负责：Skill 资产目录的发现、分组、内容查看与内置安装
- 不负责：可执行工具的注册与执行（→ tool）、Agent 定义对 Skill 的引用（→ agent_definition）

## 关键概念
- Skill 定义：SKILL.md 的 frontmatter，skill_id 即其中的 name。
- 分组：skill_id 到分组的独立映射，未映射的 Skill 归入 default。
- 内置 Skill：随程序分发的 Skill 资产，在目标目录不存在时安装到用户 Skill 目录。
- 目录快照：Skill 目录路径与修改时间快照，用于判断是否重新扫描。

## 需求约束
- SKILL-01 Skill 的 name 必须等于 skill_id，且必须满足文件目录名安全规则：允许 Unicode、空格与大小写，不得包含路径分隔符、Windows 非法字符与控制字符，不得为 `.`、`..` 或 Windows 保留设备名，不得以空格或点号结尾。
- SKILL-02 Skill 的 description 必须非空；额外元数据必须为字符串到字符串的映射。
- SKILL-03 SKILL.md 解析或校验失败的目录必须跳过，不得阻止其他 Skill 加载。
- SKILL-04 多个目录声明同一 skill_id 时必须保留排序最前的目录，后续重复项必须跳过。
- SKILL-05 内置 Skill 仅在目标目录不存在时安装，不得覆盖已存在的 Skill。
- SKILL-06 内置 Skill 安装必须以进程锁串行化；锁等待超时 10 秒，锁文件超过 120 秒视为过期。
- SKILL-07 Skill 设置中的 Skill 根目录必须非空；内置 Skill 安装完成后必须刷新 Skill 仓储。
- SKILL-08 Skill 分组必须独立于 SKILL.md 保存；未分组 Skill 的默认分组必须为 default。
