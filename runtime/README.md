# 本地 API 与兼容服务

| 文件 | 职责 |
|---|---|
| [launch.py](launch.py) | 初始化兼容运行时和各子系统 |
| [web_dispatch.py](web_dispatch.py) | 处理 HTTP 请求和返回值 |
| [conversation.py](conversation.py) | 管理对话与流式响应 |
| [engineering_protocol.py](engineering_protocol.py) | 描述工程修复消息 |

独立服务由 Rust [aiosd](../rust/crates/aios-web/src/bin/aiosd.rs) 启动。[命令行示例](../docs/native-engineering-demo.md)使用回环 API，不需要浏览器。
