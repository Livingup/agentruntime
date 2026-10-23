# SQLite 安全维护 sqlite-safety-maintenance

- 方案：受控日志库在 Runtime 启动时取得进程生命周期共享 presence 租约；离线压缩必须取得独占 presence 租约，未取得时保持待处理。
- 方案：SQLite 仓储公开方法以操作租约包裹完整查询/事务；安全维护取得独占维护租约，仅等待有界时间，超时返回 busy/deferred。
- 方案：同一数据库的维护通过独立 advisory lock 文件协调多个 Runtime 进程；未参与该协议的进程由 SQLite busy timeout 兜底。
- 方案：物理压缩先写 pending manifest（绑定库路径、identity、epoch），在仓储构造前执行；VACUUM INTO staging 副本，校验 schema signature 与 quick_check 后原子替换，失败保留 manifest 与备份。
- 不变量：安全维护不得直接删除或改写 WAL/SHM 文件。
- 不变量：维护期间仓储操作必须等待维护租约释放，不得并发读写。
- 不变量：压缩失败或中断必须保留源库与 pending manifest，下次启动可重试。
