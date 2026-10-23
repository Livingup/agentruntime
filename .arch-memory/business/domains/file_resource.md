# 文件资源 file_resource

## 边界
- 负责：文件资源创建、URL 导入、上传任务、归档与对象存储
- 不负责：工作区文件的直接读写编辑（→ workspace）

## 关键概念
- 文件资源：以内容哈希标识的统一资源，由资源档案、本地缓存与可选对象存储地址组成。
- 资源类别：按 MIME 分为图片与 PDF。
- 内容去重：相同内容哈希复用已有资源档案。
- 上传任务：进程内异步作业，提供状态与增量事件。
- 对象存储：阿里云 OSS；未配置时资源仅保留本地缓存。
- 远程导入：按 URL 下载后进入统一创建流程。

## 状态流转
上传任务：queued → running → completed；取消时 queued/running → cancelling → cancelled；失败 → failed。

## 需求约束
- FILE_RESOURCE-01 文件资源 MIME 仅限 image/jpeg、image/png、image/webp 与 application/pdf；其他类型不得创建。
- FILE_RESOURCE-02 内容哈希相同的文件必须复用已有资源档案，不得重复写入本地缓存或对象存储。
- FILE_RESOURCE-03 批量创建与 URL 导入的批次不得为空，单批数量不得超过配置上限。
- FILE_RESOURCE-04 远程 URL 导入仅限 http 或 https，下载内容不得超过请求声明的单文件上限。
- FILE_RESOURCE-05 删除文件资源必须清理资源档案、本地缓存与已存在的对象存储对象；单步失败不得阻断其余步骤。
- FILE_RESOURCE-06 上传失败或取消不得留下未建档的本地缓存文件。
- FILE_RESOURCE-07 上传任务仅限进程内有效，进程重启后不得恢复；已进入终态的任务不得再变更状态。
- FILE_RESOURCE-08 对象存储访问密钥不得在设置查询响应中以明文返回，仅可返回是否已配置。
