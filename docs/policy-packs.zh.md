# 内置策略包

[English](policy-packs.md) · [中文目录](README.zh.md)

策略包只追加到用户前缀，不替换驱动原生模板，也不赋予工具、文件、数据或投递权限。Codex 的专用基础文件不会交给其他驱动。

普通会话默认使用 `general`；受信工程绑定加 `developer`；启用多 Agent 的工作流按真实职责选 `role-lead`、`role-worker` 或 `role-review`，solo 匹配前两者。共享群扩展有实际启用的共享目的地时，共享前台选 `public-group-runtime`，经核验的 Owner 私域管理会话选 `public-group-ops`。隔离审稿只追加通用、审稿及可选工程包和独立的审阅权限说明，不读业务偏好；须使用不含业务提示词或工具配置的原生审稿配置。

```sh
azimuthctl packs list --json
azimuthctl packs render general developer --locale zh
azimuthctl inspect prompt SESSION_ID --config ./demo/config.json --json
```

`inspect session` 也能查看同一装配视图。预测、驱动发送、确认消费分别报告，无证据则标未知。共享前台、任务内自省和不存在会话得到同形的不可用答复。旧四包完整选择兼容映射到自动集合，部分选择可先看映射再选新 ID。显式 `none` 或空列表仍停用；独立旧工程手册不作为四包别名。

偏好库保留完整 `text`：热规则可注入 `summary`，索引只放单行场景名词 `trigger`，冷规则不投影；能力与角色只过滤投影，不增加权限。根据当前任务显示的层、ID 和版本按需读取：

```sh
pref-read global/example-rule --revision 7
azimuth-pref-read channel:CEXAMPLE/example-rule --revision 7 --json
```

只在当前租约、同一可见域、同一版本内读已投影规则。裸 ID 必须唯一。默认 stdout 只有完整原文，失败只走 stderr；原生客户端可调用 `preference_read`。没有冷读入口的客户端先不要迁索引，版本变化时先刷新投影。
