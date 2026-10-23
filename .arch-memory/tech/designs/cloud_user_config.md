# 云用户配置 cloud_user_config · 技术设计

## 本机引导
- 方案：bootstrap 凭据以单行 SQLite 保存 enabled、backend、host、port、database、username、password、sslmode 与连接池；configured 要求全部非空（依据 CLOUD_USER_CONFIG-01）。
- 不变量：bootstrap 密码只保存在本机 SQLite，PG 不保存 bootstrap 凭据（依据 CLOUD_USER_CONFIG-01）。
- 方案：readiness 按 CLOUD_USER_CONFIG-02 的四项条件判定，状态与共享快照都存放在本机 SQLite。
- 方案：本机快照保存 PG 的 config_key、revision 与 items，供启动读取与进程缓存回填（依据 CLOUD_USER_CONFIG-03）。

## PG 存储
- 方案：cloud_user_config_items 以 (namespace,item_id) 为主键，数据库 trigger 维护全局 revision；Runtime 进程缓存按 revision 轮询刷新，成功写入或读取后更新本机快照。
- 方案：PG 写不可用时抛 CloudUserConfigWriteUnavailableError，设置写入不得退回本地 SQLite。

## 重配置与引导守卫
- 方案：重配置先用候选连接无副作用读取权威快照，再以 BEGIN IMMEDIATE 单事务提交凭据、快照与 OSS 决定，config_key 必须匹配（依据 CLOUD_USER_CONFIG-04）。
- 方案：保存后响应 restart_required，当前进程继续使用启动时的数据库目标；首次引导完成时通过 on_bootstrap_ready 在同进程激活完整模式（依据 CLOUD_USER_CONFIG-05）。
- 方案：引导守卫放行 /api/health、/api/auth/* 与 /api/runtime-bootstrap/*；已认证请求在 readiness 未完成时返回 503，未认证请求交给认证边界（依据 CLOUD_USER_CONFIG-08）。

## 系统设置
- 方案：系统设置读取 ConfigRegistry 快照并返回原始 YAML、结构化配置、sections 与持久化清单；不提供写接口（依据 CLOUD_USER_CONFIG-07）。
- 方案：敏感键按 secret、password、token、api_key、apikey、access_key、private_key 等关键词掩码为 ********（依据 CLOUD_USER_CONFIG-07）。
- 方案：持久化清单按 user_global_reusable_config、machine_local_config、project_workspace_data、runtime_history_diagnostic_state 四类说明边界，不迁移、不创建文件。

## 本地迁移
- 方案：本地配置迁移覆盖 prompt、agent 定义、LLM registry、图片生成、web 工具、上下文压缩、MCP 与 LACP 设置，支持按 overwrite 覆盖同名项。
