# 文件资源 file_resource · 技术设计

## 创建与去重
- 方案：创建统一经过 MIME 校验、SHA-256 内容哈希、资源档案查询、本地缓存写入、对象存储上传与建档；命中内容哈希时直接复用档案（依据 FILE_RESOURCE-02）。
- 不变量：MIME 校验先于任何写入，仅接受 FILE_RESOURCE-01 规定的类型。
- 方案：批量创建先校验批次与 file_resource_batch_limit，再逐项进入创建流程（依据 FILE_RESOURCE-03）。
- 方案：URL 导入仅接受 http/https；MIME 依次取声明值、Content-Type、内容猜测；大小同时按 Content-Length 与分块累计校验 max_bytes（依据 FILE_RESOURCE-04）。
- 不变量：对象存储失败或取消时回滚本地写入；档案写入前取消时同时删除本地与对象存储内容（依据 FILE_RESOURCE-06）。

## 本地存储与删除
- 方案：本地路径为 {root}/{category}/{hash前两位}/{hash}.{ext}；写入先落临时文件再替换，目标已存在时跳过，删除按 missing_ok 处理。
- 方案：删除顺序为资源档案、本地缓存、对象存储；每一步独立捕获异常并继续后续步骤（依据 FILE_RESOURCE-05）。

## 上传任务
- 方案：上传任务保存在进程内映射，由单线程执行器处理；事件序号单调递增，进程内最多保留 500 条，SSE 在终态结束（依据 FILE_RESOURCE-07）。
- 方案：取消先把任务置为 cancelling，执行线程在检查点转为 cancelled；终态任务忽略取消请求。

## 对象存储设置
- 方案：对象存储网关仅支持 aliyun_oss；endpoint、region、bucket、public base、prefix 与连接超时来自设置，超时必须大于 0。
- 不变量：设置查询只返回 AccessKey 是否已配置，不返回明文（依据 FILE_RESOURCE-08）。
