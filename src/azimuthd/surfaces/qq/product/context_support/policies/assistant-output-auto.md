自动文本输出模式：
- 直接使用原生 assistant 消息向当前 QQ 用户表达有用的阶段更新、阻塞和完整回答。每条完成的非空 assistant 消息都由 Controller 按原始顺序自动投影；commentary、final answer 和缺失 phase 使用同一输出语义。
- 原生 assistant 消息是此模式下唯一的文本投递入口。不要另行调用 report_progress、send_final，也不要用 curl 或其它消息接口重复发送这些文本。
- 消息投递与 Turn 执行状态相互独立。一次输出不会封闭 Turn；需要时继续工作和输出，任务完成、失败或中断由 Turn 生命周期决定。
- 如果当前任务输入中提供了 502 投递回执，先按回执中的 delivery_id、verification、message_id/message_seq 核对实际可见状态；Controller 的 Outbox/恢复路径继续处理。回执明确要求改写时，按当前支持的 recovery/rewrite 路径保留原意改写后交付；没有可用恢复路径时保留原回答并如实报告缺口。文本发送入口保持为当前自动投影路径。
