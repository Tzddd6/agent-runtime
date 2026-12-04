# 独立 aiosd 聊天验收

本轮从 `63200e6` 建立候选分支 `feature/native-chat-63200e6`。浏览器的文本聊天由 `aiosd` 处理，模型凭据由同目录的 `aios-model-service` 在内存中管理。运行聊天只需这两个 Rust 可执行文件，网页静态资源随编译嵌入。

## 启动

```sh
cargo build --manifest-path rust/Cargo.toml --locked --offline \
  -p aios-web --bin aiosd -p aios-model-service --bin aios-model-service
AIOS_OFFLINE_CHAT=1 rust/target/debug/aiosd --data-dir /tmp/aios-chat-test --port 18892
```

打开 `http://127.0.0.1:18892/`。需要云端聊天时，省略 `AIOS_OFFLINE_CHAT`，在控制台的模型配置中显式保存并选择配置。模型服务退出后需要重新保存凭据。

独立入口支持文本、多轮上下文、知识库摘录、SSE 和取消。会话写入本地数据目录。请求 ID 用来识别已完成或已中断的重复请求。服务重启后，持续运行中的旧对话会标记为中断，需要用户重新发起。两个 `aiosd` 不能同时打开同一个数据目录。

## 核验

```sh
python3 -B tools/validate_native_chat.py rust/target/debug/aiosd
```

脚本启动全新的 `aiosd` 和 Rust 模型服务。它检查多帧返回、显式取消、断连、超时、强制退出重启、已落盘会话和请求冲突。在真实业务中，模型输出、取消时刻和计费由所选供应商共同决定。
