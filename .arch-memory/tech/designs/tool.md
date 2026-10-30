# 工具运行时 tool · 技术设计

## 注册与校验
- 方案：工具模块导入时通过装饰器构造工具定义并登记到进程内全局仓储；本地工具工厂在装配网关前导入各工具模块。
- 不变量：工具名、描述与分组校验失败时不得登记（依据 TOOL-01）。
- 不变量：blocking 工具必须声明调度池与操作名，direct 工具不得声明（依据 TOOL-02）。
- 不变量：循环控制决策白名单在登记时固化，结果越权时转为协议错误（依据 TOOL-04）。

## Schema 生成
- 方案：各 LLM 平台注册独立 Schema 生成器，缓存随工具定义与请求模型修订刷新；刷新失败向请求方报错，不回退旧 Schema（依据 CONVERSATION_MESSAGE-01）。
- 方案：生成后递归移除 title 注解，保留 properties、required、description、type、enum、items；properties、$defs 与 patternProperties 下的键名不做过滤。
- 不变量：工具运行上下文不进入 Schema（依据 TOOL-05）。

## 执行与结果
- 方案：工具执行统一返回统一结果模型；执行异常、参数校验失败与阻塞池过载都转换为结构化失败结果（依据 TOOL-03）。

## 前端调试
- 方案：每个调试会话在本机 127.0.0.1 随机端口启动独立线程 HTTP 代理，保留目标页面的路径、查询与 fragment，并向 HTML 注入元素选择脚本。
- 方案：元素选择经代理回传 Runtime 通信接口，再以 frontend.debug.element.selected 事件发布到会话绑定的 communication_stream（依据 TOOL-07）。
- 不变量：目标地址仅限 http 或 https（依据 TOOL-06）。
