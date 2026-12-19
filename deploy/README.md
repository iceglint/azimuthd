# Cortex 部署源码

- `cortex/`：统一 systemd 服务、原生宿主准备和部署入口。
- `shared-render-service/`：仍在使用的公共图片渲染服务源码及测试。
- `apparmor/`：本机 Codex 沙箱/网络策略参考，非单实例 Controller 发布。

旧单群、异地和 Supervisor 单实例安装脚本已退场；历史版本由 Git 恢复。

## Cortex Codex 模型目录定时巡检

`cortex/cortex-model-catalog-watch.service` 是 Cortex 部署的独立 oneshot；
它和 Slack 模型选择共用 `azimuthd.surfaces.slack.product.models.model_catalog_watch`。
部署该模块后，从线上 Git 检出安装单元到 `/etc/systemd/system/` 并执行
`systemctl daemon-reload`。原有 `cortex-model-catalog-watch.timer`、状态目录
和通知目标不变。验收时运行一次 service，检查
`/srv/cortex/model-catalog-watch/health.json`
的新时间戳、`ok`、`component_version` 和 `catalog.attempts`。
