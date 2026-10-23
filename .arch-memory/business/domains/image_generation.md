# 图片生成 image_generation

## 边界
- 负责：图片生成工具、图片生成设置（独立执行策略组）与生成产物落盘
- 不负责：通用模型注册（→ llm）、资源存储（→ file_resource）

## 关键概念
- 图片生成设置：单独保存图片生成所用执行策略组，与通用 LLM 默认策略分离。
- 生成模式：generate 文本生图与 edit 参考图编辑。
- 参考图与遮罩：参考图可来自 URL 或本机路径，遮罩同样二选一。
- 产物落盘：上游返回的图像统一登记为文件资源。
- 请求留痕：内联图像数据以占位符替换。

## 需求约束
- IMAGE_GENERATION-01 图片生成必须使用图片生成设置指定的执行策略组；未配置或无可用候选时不得发起请求。
- IMAGE_GENERATION-02 未显式指定模式时，提供参考图必须按 edit 处理，未提供参考图必须按 generate 处理。
- IMAGE_GENERATION-03 generate 不得携带参考图；edit 必须至少提供一张参考图。
- IMAGE_GENERATION-04 上游协议仅限 OpenAI Images、OpenAI Responses 与 Codex Responses。
- IMAGE_GENERATION-05 生成数量必须在 1~10 之间；输出尺寸必须在允许范围内。
- IMAGE_GENERATION-06 编辑参考图不得超过 16 张；遮罩仅限 URL 或本机路径之一。
- IMAGE_GENERATION-07 透明背景仅限 png 或 webp 输出；输出压缩参数仅限 jpeg 或 webp。
- IMAGE_GENERATION-08 生成结果必须登记为文件资源后才能返回，不得仅返回上游临时地址。
- IMAGE_GENERATION-09 请求留痕不得保存内联 base64 图像数据，必须以占位符替换。
