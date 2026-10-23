# Skill 资产 skill · 技术设计

## 发现与校验
- 方案：仓储扫描 Skill 根目录的一级子目录，读取 SKILL.md 的 frontmatter；目录快照变化时重新扫描。
- 不变量：name 必须等于 skill_id，并满足文件目录名安全规则（依据 SKILL-01）。
- 不变量：解析或校验失败的目录必须跳过；重复 skill_id 保留排序最前的目录（依据 SKILL-03、SKILL-04）。

## 分组
- 方案：分组以 skill_id 到 group 的独立 YAML 保存；设为 default 时删除该映射（依据 SKILL-08）。

## 内置安装
- 方案：安装器仅在目标目录不存在时复制内置资产，使用进程锁与锁文件串行化，锁等待 10 秒、过期 120 秒（依据 SKILL-05、SKILL-06）。
- 方案：复制先写入 staging 目录再原子改名，排除 `.git`、`__pycache__`、manifest.json 与字节码、锁文件。
- 不变量：安装完成后必须刷新 Skill 仓储（依据 SKILL-07）。
