# Python 客户端

[client.py](client.py) 连接本地服务。[interface.py](interface.py) 定义调用入口，[hub.py](hub.py) 管理智能体清单。

四类请求分别位于 [模型](llm/)、[工具](tool/)、[记忆](memory/) 和 [存储](storage/) 目录。服务端的参数处理可对照 [Rust SDK 接口](../rust/crates/aios-web/src/bin/aiosd/sdk.rs)。

[Python 示例](../examples/) · [返回项目首页](../README.md)
