# sub2api-king 源码说明

本仓库发布经过清理的定制源码快照，保留原项目的许可证及版权声明。

## 2026-12-14 同步

本次快照基于 2026-12-13 的定制源码 `29eff06e9a8db13e7c7ef12f301aafb23f5d52f8`，合并了官方 v0.2.29。上次发布的提交为 `b7e97ec56661466cd5811f30de37b27a28fa7b1f`。

- SmartWS 支持连接预热和空闲连接复用。管理员可在「系统设置 → 网关服务」调整单账号和单进程的连接上限。
- SmartWS 与 HTTP 共用请求处理逻辑，按模型和服务档位匹配连接，按回合传递响应元数据。
- 用量记录、查询和导出支持区分上游 HTTP 与 WebSocket，并标注连接来源和回落情况。
- 新增 Ollama Cloud 渠道监控和上游协议记录所需的数据库迁移。历史用量保留原值。

配置方法、复用条件和统计口径见 [SmartWS 使用说明](docs/smartws-prewarm.md)。

## 2026-12-11 同步

- 源码基线：`885b02e86e060a66b17dbf5af393f89bf71958e4`，截至 2026-12-08 的部署版本。
- 包含基于官方 v0.2.26 后端的定制功能，以及管理员权限密钥页面修复。
- 上一次发布快照：`9051f0712067712d5b83fced9c12a11c07c2fe3f`，2026-11-08。

主要更新：

- 分组 429 自动停调、可配置重试次数和请求级重试预算。
- SmartWS 恢复、会话复用、错误诊断脱敏和重复终止事件修复。
- GPT-6.2 与 Ultrafast 支持、分组控制和免费档位计费修复。
- 分组降智检测、审核用户范围及审核服务故障处理。
- Codex 工具历史、Goal 和 Agent 上下文通知兼容。
- 认证后端过载时同账号最多重试一次，避免误判凭据失效。
- 管理员权限密钥创建、轮换、撤销和权限配置界面。
- 与这些功能对应的数据库迁移及公开配置文档。

## 发布范围

保留业务源码、构建资源、部署模板、数据库迁移和公开产品文档。测试、测试数据、内部方案、部署记录、运行配置及凭据不在此源码快照中。

上次发布对 OAuth 的清理继续保留：相关 OAuth 流程需要部署者提供客户端凭据；仓库不附带默认客户端秘密。配置方式见 `deploy/.env.example` 和 `deploy/README.md`。

## 构建

使用根目录 Dockerfile 可构建包含前端资源的镜像：

```sh
docker build -t sub2api-king:local .
```

也可在安装 Go 1.27.5、Node.js 和 pnpm 9 后分别构建：

```sh
cd frontend
pnpm install --frozen-lockfile
pnpm run build
cd ../backend
CGO_ENABLED=0 go build -tags embed -trimpath -o bin/server ./cmd/server
```

前端构建包含 TypeScript 检查，不依赖未发布的测试文件。
