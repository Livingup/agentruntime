# 工作区文件 workspace

## 边界
- 负责：工作区文件树、git 状态、项目 memory 文件的 REST 与文件读写编辑搜索工具
- 不负责：文件资源的上传归档与对象存储（→ file_resource）、终端（→ terminal）

## 关键概念
- 工作区根：文件工具请求声明的项目根目录，所有写操作的目标必须位于其内。
- 项目记忆：每个 Agent 在工作区 `.spread-ai/memory/<agent_id>/memory.md` 的专属记忆文件。
- 连续行替换：以 Agent 已读取的原始连续行块作为匹配依据，命中必须唯一。
- 内容 SHA256：读取结果携带的文件内容摘要，作为后续覆盖或删除的并发校验值。
- 大行切片：单行内容超过行读取上限时，按行号与行内字符偏移单独读取。

## 需求约束
- WORKSPACE-01 文件工具的项目根必须存在且为目录；所有读写目标必须位于项目根内，越界路径必须拒绝。
- WORKSPACE-02 写入类文件工具不得操作目录、符号链接与 `.git` 受保护目录，仅限操作普通文件。
- WORKSPACE-03 file_modify 的每个连续行块必须在目标文件中唯一命中；包含混合换行符的文件必须拒绝修改。
- WORKSPACE-04 file_create 默认不得覆盖已有文件；覆盖必须提供旧文件内容的 SHA256。
- WORKSPACE-05 file_delete 与 file_move 必须提供删除或移动原因；覆盖移动目标必须提供目标文件的 SHA256。
- WORKSPACE-06 file_read 一次仅限 5 个文件、每段仅限 1500 行；单行超过 2000 字符时必须改用按字符偏移的读取工具。
- WORKSPACE-07 image_read 与 image_save 仅限 png、jpeg、webp、gif 格式；远程图片地址仅限 http 或 https。
