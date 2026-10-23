# 终端 terminal · 技术设计

## 归属与作用域
- 方案：终端作用域由 agent_instance_id 显式确定；持久化与事件路由的 owner 桶按 scene、task、communication_stream 的优先级选择。
- 方案：终端列表按 owner 桶读取后，再按 agent_instance_id 过滤（依据 TERMINAL-02）。

## 终端宿主
- 方案：每个终端挂载平台原生 shell，Windows 使用 PowerShell 5.1、macOS 使用 zsh、Linux 使用 bash（依据 TERMINAL-03）。
- 方案：输出按 50 毫秒时间窗合并，单批上限 16384 字符或 32 块；进程内环形缓冲保留最近 1000 块或 100000 字符。

## 命令生命周期
- 方案：命令提交后进入运行态，终端保持 busy，直到 Shell Integration 完成标记写入（依据 TERMINAL-04）。
- 方案：读取支持尾部、分页、增量与检索模式；单次读取按 wait_timeout 预算等待新输出或命令结束，超时返回当前输出与续读位置（依据 TERMINAL-05）。
- 方案：关闭终端将状态置为空闲并保留记录；删除终端删除记录与输出数据（依据 TERMINAL-07）。

## 容量
- 不变量：活跃终端总数上限 200，单个 agent_instance 上限 16（依据 TERMINAL-06）。
