# IEOR 4526 Fall 2026

在 GCP Jupyter 上打开并运行：

`IEOR4526_HN_GCP.ipynb`

1. 把第一个配置单元格里的 `PROJECT` 和 `BUCKET` 改成你的值。
2. 按顺序运行。connected components 前必须设置 checkpoint 目录（notebook 已写）。
3. 跑到 API 单元格时，用弹出的输入框粘贴 Claude / OpenAI key。不要把 key 写进 notebook。
4. 先把 `RUN_FULL = False` 保持不变，确认 50 条预览 JSON 正常后，再改成 `True` 跑全量。
5. 下载 `human_eval_200.csv`，自己填写 `human_tone` 和 `human_stance`，然后再跑评估单元格。

本地辅助脚本和模块在 `scripts/`、`src/`，课程提交以 GCP notebook 为准。
