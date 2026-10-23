# 日志管理 logs_management · 技术设计

## 清理范围
- 方案：受控存储固定为 LOGS-01 规定的五类库与目录；上下文压缩同时包含数据库与归档目录（依据 LOGS-01）。
- 方案：生命周期过滤取已结束任务与已归档场景的并集；场景过滤会展开为其任务（依据 LOGS-02）。
- 方案：预览只统计行数与空间，不执行 DELETE、checkpoint 或 VACUUM；执行清理才删除行（依据 LOGS-03、LOGS-04）。
- 方案：上下文压缩归档文件删除前先 resolve，并校验位于归档根目录内（依据 LOGS-06）。

## 空间释放
- 方案：logical_only 只删除数据并报告 freelist 空间；safe_physical_release 经 sqlite-safety-maintenance 的维护网关执行 checkpoint/VACUUM（依据 LOGS-04）。
- 方案：release_only 仅用于重试空间释放，必须同时满足 execute 与 safe_physical_release（依据 LOGS-04）。
- 方案：物理释放结果分为 released、skipped_no_changes、requires_runtime_restart、requires_more_space、deferred_busy、failed；数据已删除但压缩未完成时 outcome 为 data_deleted_compaction_pending（依据 LOGS-07）。

## 任务
- 方案：清理任务由单线程执行器串行运行，状态为 queued/running/succeeded/failed；任务状态保存在进程内，重启不恢复（依据 LOGS-05）。
- 方案：任务列表只返回当前进程未完成的 execute 任务；预览任务和已完成任务不进入恢复列表。
- 方案：执行清理先提交数据删除；空间释放未完成时保留 pending compaction，后续可经 release_only 重试（依据 LOGS-07）。
