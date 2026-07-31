# longcom

基于 WebSocket 的长连接推送服务。业务侧通过 tRPC/HTTP 获取 Token、查询在线状态并下发消息；客户端经 WebSocket 与 Broker 保持长连接；多节点间通过 Kafka 转发消息，用户状态与路由信息存储在 Redis。

模块路径：`github.com/tylerxiao/longcom`

---

## 功能概览

| 能力 | 说明 |
|------|------|
| 长连接接入 | 基于 [gnet](https://github.com/panjf2000/gnet) 的高并发 WebSocket 服务 |
| 控制面 RPC | 基于 [tRPC-Go](https://trpc.group/trpc-go/trpc-go) 暴露 HTTP 协议接口 |
| Token 鉴权 | JWT（HS256），用于建连前校验身份与业务维度 |
| 消息推送 | 支持按连接 / 按用户 / 按 Topic 广播；跨节点经 Kafka 消费转发 |
| 在线状态 | Redis 记录用户所在节点及建连/断连时间 |
| 业务回调 | 上行消息、建连、断连事件 HTTP 回调（见 `broker/callback.go`） |

更详细的连接管理与 Redis 结构设计见 [docs/conn_manage.md](docs/conn_manage.md)。

---

## 架构划分

```
                    ┌─────────────────────────────────────────┐
                    │              业务 / 网关调用方              │
                    └───────────────┬─────────────────────────┘
                                    │ tRPC HTTP (GetToken / SendMessage* / …)
                                    ▼
┌───────────────────────────────────────────────────────────────────┐
│                         cmd/main.go                                │
│  tRPC Server + broker.Server 生命周期 (go-svc)                      │
└───────────────────────────────┬───────────────────────────────────┘
                                │
        ┌───────────────────────┼───────────────────────┐
        ▼                       ▼                       ▼
┌───────────────┐      ┌────────────────┐      ┌─────────────────┐
│ broker/       │      │ logic/         │      │ repo/           │
│ 连接、分组、   │◄────►│ Token、用户状态 │◄────►│ MQ、WS、日志、   │
│ 心跳、RPC 实现 │      │                │      │ 指标、HTTP 等    │
└───────┬───────┘      └────────────────┘      └────────┬────────┘
        │                                                │
        │ WebSocket (gnet)                               │ Kafka / Redis
        ▼                                                ▼
┌───────────────┐                              ┌─────────────────┐
│ 客户端长连接   │                              │ 外部中间件       │
└───────────────┘                              └─────────────────┘
```

**分层职责：**

| 目录 | 职责 |
|------|------|
| `cmd/` | 程序入口：注册 tRPC Filter、启动 Broker、暴露 pprof |
| `broker/` | 核心服务：WebSocket 接入、gnet 事件、连接分组、Kafka 消费、RPC Handler |
| `logic/` | 纯业务逻辑：JWT Token 签发/校验、Redis 用户状态读写 |
| `protocols/` | Protobuf 定义及生成的 tRPC 桩代码 |
| `config/` | TOML/YAML 配置加载与模板 |
| `repo/` | 基础设施封装：消息队列、WebSocket 工具、访问日志、错误码、指标等 |
| `docs/` | 设计文档 |

---

## 目录结构

```
longcom/
├── cmd/
│   └── main.go                 # 入口
├── broker/                     # 长连接 Broker 实现
├── logic/                      # Token、在线状态
├── protocols/                  # longcom.proto 及生成代码
├── config/                     # config.toml、trpc_go.yaml、redis.toml
├── repo/
│   ├── accesslog/              # tRPC 访问日志 Filter（zap）
│   ├── mq/kafka/               # Kafka 生产者/消费者
│   ├── mq/noop/                # 空实现 MQ（测试用）
│   ├── ws/                     # WebSocket 协议栈
│   ├── request/                # HTTP 客户端（含重试）
│   ├── metrics/                # 指标上报（当前为 no-op）
│   ├── merrors/                # 统一错误码
│   ├── message/                # 消息 ID 等工具
│   ├── backoff/                # 退避策略
│   └── wrapper/                # WaitGroup 封装
├── docs/
│   └── conn_manage.md          # 连接管理设计
├── Dockerfile
├── go.mod
└── go.sum
```

---

## 依赖说明

### 运行环境

| 依赖 | 版本要求 | 用途 |
|------|----------|------|
| **Go** | ≥ 1.21（见 `go.mod`） | 编译与运行 |
| **Redis** | 建议 5.x+ | 用户在线状态、节点路由（`logic/state_logic.go`） |
| **Kafka** | 与 Sarama 客户端兼容 | 跨节点消息广播（`repo/mq/kafka`） |

> **注意：** 当前 `logic/state_logic.go` 中 Redis 地址写死为 `127.0.0.1:6379`；`config/redis.toml` 尚未接入代码，部署前请改代码或在本机起 Redis。Kafka 地址在 `config/config.toml` 的 `[mq_config]` 中配置。

### Go 直接依赖（`go.mod` require）

| 包 | 用途 |
|----|------|
| `trpc.group/trpc-go/trpc-go` | RPC 框架、Filter、日志、Server |
| `github.com/panjf2000/gnet` | 高性能事件循环与 WebSocket 监听 |
| `github.com/gorilla/websocket` / `github.com/gobwas/ws` | WebSocket 协议处理 |
| `github.com/Shopify/sarama` | Kafka 客户端 |
| `github.com/gomodule/redigo` | Redis 客户端 |
| `github.com/dgrijalva/jwt-go/v4` | JWT Token |
| `github.com/google/uuid` | 节点 ID 等 |
| `go.uber.org/zap` | 结构化日志（accesslog） |
| `github.com/BurntSushi/toml` | 读取 `config.toml` |
| `github.com/judwhite/go-svc` | 进程守护 / 信号优雅退出 |
| `github.com/hashicorp/go-retryablehttp` | 带重试的 HTTP 回调 |
| `github.com/panjf2000/ants/v2` | 协程池 |
| `google.golang.org/protobuf` | Protobuf 运行时 |

间接依赖（如 `golang.org/x/net`、`fasthttp` 等）由 `go mod tidy` 自动解析，见 `go.sum`。

### 配置文件

| 文件 | 说明 |
|------|------|
| `config/config.toml` | 业务配置：环境、JWT 密钥、WebSocket 监听地址、Kafka Topic 等 |
| `config/trpc_go.yaml` | tRPC 框架：服务端口、Filter、日志路径 |
| `config/redis.toml` | Redis 连接模板（预留，代码侧待接入） |
| `config/*.tpl` | 配置模板，部署时可渲染生成正式配置 |

---

## 配置要点

### `config/config.toml` 主要字段

```toml
env = "development"
jwt_secret = "your-secret"          # JWT 签名密钥，生产环境务必更换
tcp_address = "0.0.0.0:9799"        # WebSocket 监听地址（gnet）
topic_push_pool = 10000             # Topic 推送协程池大小

[mq_config]
# PushByAliasTopicConsumerConfig / PushAllTopicConsumerConfig / …
# 各 Topic 的 BrokerAddr、Topic 名、SASL 等
```

### `config/trpc_go.yaml` 主要字段

| 项 | 默认值（示例） | 说明 |
|----|----------------|------|
| `server.service[0].port` | `19039` | tRPC HTTP 服务端口 |
| `server.admin.port` | `8081` | 管理/指标端口 |
| `server.filter` | `recovery`, `accesslog` | 服务端 Filter 链 |

### 监听端口汇总

| 端口 | 协议 | 说明 |
|------|------|------|
| `9799`（可配置） | WebSocket | 客户端长连接（`tcp_address`） |
| `19039` | HTTP/tRPC | 控制面 RPC |
| `6060` | HTTP | Go pprof（`main.go` 固定开启） |
| `8081` | HTTP | tRPC Admin（见 yaml） |

---

## 构建与启动

### 1. 获取代码与依赖

```bash
git clone https://github.com/phper-xiao/longcom.git
cd longcom

# 建议使用国内代理（可选）
export GOPROXY=https://goproxy.cn,direct

go mod download
```

### 2. 准备配置

```bash
cp config/config.toml.tpl config/config.toml   # 若使用模板
cp config/trpc_go.yaml.tpl config/trpc_go.yaml # 若使用模板
# 编辑 config.toml：jwt_secret、Kafka、tcp_address
# 编辑 trpc_go.yaml：端口、日志目录
```

确保 **Redis**（默认 `127.0.0.1:6379`）与 **Kafka** 可达，或与代码/配置一致。

### 3. 编译

```bash
go build -o bin/longcom ./cmd/
```

### 4. 启动

在项目根目录执行（需能读到 `./config/config.toml` 与 tRPC 配置）：

```bash
./bin/longcom -conf ./config/trpc_go.yaml
```

开发态可直接：

```bash
go run ./cmd/ -conf ./config/trpc_go.yaml
```

启动成功后：

- WebSocket：`ws://<host>:9799/...`（具体路径见 `broker/websocket.go`）
- RPC：HTTP 调用 `trpc.svip.longcom.LongCom` 下各方法（见 `protocols/longcom.proto`）

### 5. 验证

```bash
# 编译检查
go build ./...

# pprof（可选）
curl http://127.0.0.1:6060/debug/pprof/
```

---

## RPC 接口（`protocols/longcom.proto`）

| 方法 | 调用方 | 说明 |
|------|--------|------|
| `GetToken` | 业务 | 签发 WebSocket 建连 Token |
| `Connect` | 网关 | 校验 Token 并建立长连接（逻辑在 broker） |
| `SendMessage` | 内部 | 向指定连接发消息 |
| `SendMessageByUser` | 业务 | 向某用户所有连接发消息 |
| `SendMessageByTopic` | 业务 | 向 Topic 下所有在线用户广播 |
| `GetUserState` | 业务 | 查询用户在线/节点信息 |
| `GetOnlineUsers` | 业务 | 获取 Topic 在线用户列表 |

重新生成桩代码（需安装 `trpc` CLI 与 protoc 工具链）：

```bash
cd protocols
./update_pb.sh
```

---

## Docker 部署

```bash
go build -o bin/longcom ./cmd/
docker build -t longcom:latest .
docker run -p 9799:9799 -p 19039:19039 \
  -v $(pwd)/config:/data/services/SvipLongCom/config \
  longcom:latest
```

镜像内工作目录为 `/data/services/SvipLongCom`，启动命令见 `Dockerfile`：

```text
./bin/longcom -conf ./config/trpc_go.yaml
```

---

## 典型调用流程

```
1. 业务调用 GetToken(app_name, topic, user_id, callback_url)
      → 返回短期 JWT

2. 客户端携带 Token 建立 WebSocket（tcp_address）

3. 业务调用 SendMessageByUser / SendMessageByTopic
      → 本节点直推或经 Kafka 转发到其他 Broker 节点

4. 业务调用 GetUserState 查询用户是否在线及所在节点
```

---

## 开发与测试

```bash
# 单元测试
go test ./...

# 指定包
go test ./broker/...
go test ./repo/message/...
```

---

## 许可证与说明

- `repo/ws/` 含独立 LICENSE，使用前请阅读。
- 本项目已由内部 `git.code.oa.com` 依赖迁移为公开模块（`trpc.group/trpc-go/trpc-go` 等），详见 `go.mod` 与近期提交记录。
