# 图片生成 image_generation · 技术设计

## 策略与模式
- 方案：图片生成设置只保存一个执行策略组 ID；请求按策略候选顺序解析 provider/binding，候选必须通过协议校验（依据 IMAGE_GENERATION-01）。
- 不变量：未配置策略组或候选为空时必须在发起请求前失败（依据 IMAGE_GENERATION-01）。
- 方案：未指定 mode 时按是否提供参考图判定 edit/generate；显式 mode 与参考图冲突时拒绝（依据 IMAGE_GENERATION-02、IMAGE_GENERATION-03）。
- 方案：按 api_format 分派 Images 直连与临时生图 Agent 两条路径；后者最多进行 5 轮工具调用取回图像（依据 IMAGE_GENERATION-04）。

## 请求参数
- 方案：n 按 IMAGE_GENERATION-05 校验；size 支持 auto、1024x1024、1536x1024、1024x1536 或 WxH，WxH 需满足 16 的倍数、单边不超过 3840、总像素不超过 3840x2160、宽高比 1:3~3:1。
- 方案：edit 参考图数量按 IMAGE_GENERATION-06 校验，参考图 URL 仅限 http(s) 或 data:image，mask 在 URL 与路径之间二选一。
- 方案：默认 quality=high、output_format=png；background 与 output_compression 按 IMAGE_GENERATION-07 校验。

## 产物与留痕
- 方案：Images 返回的 b64 或 URL 结果统一经 file_resource 创建资源，按原始顺序返回 resource_id 与存储地址（依据 IMAGE_GENERATION-08）。
- 禁止：请求留痕中的 data:image base64 只保留 MIME 前缀与占位符，不得保存完整内联数据（依据 IMAGE_GENERATION-09）。
