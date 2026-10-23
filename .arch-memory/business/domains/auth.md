# auth

## 边界
- 不负责云账号与跨 Runtime 同步，不负责远程访问通道。

## 关键概念
- 登录会话是登录或首次初始化创建的设备会话，凭 Bearer token 访问 Runtime。

## 状态流转
有效 →(空闲超过 AUTH-01 时限或到达 AUTH-02 上限) 已过期；有效 →(登出) 已撤销。

## 需求约束
- AUTH-01 Runtime 登录会话每次认证成功后，过期时间必须顺延至当前时间后 30 天。
- AUTH-02 Runtime 登录会话的过期时间不得晚于会话创建时间后 90 天。
- AUTH-03 已过期或已撤销的 Runtime 登录会话不得因后续请求恢复有效。
- AUTH-04 认证失败的 401 响应必须携带错误码，区分令牌缺失、令牌无效、会话过期、会话撤销、账号未初始化。
- AUTH-05 access_token query token 仅限浏览器原生无法携带 Authorization header 的四类通道：通信流事件 SSE、上传任务进度事件 SSE、文件内容 GET 与场景 detach sendBeacon；其余 /api/* 仅限 Bearer Authorization header。
- AUTH-06 本地账号首次初始化仅限本机来源请求；未创建本地账号时，除健康检查与账号初始化入口外，普通 /api/* 不得因无账号向非本机客户端免认证开放。
