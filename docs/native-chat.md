# 原生聊天与会话恢复

聊天页和工程控制台由同一服务提供。聊天用于检查会话与流式传输，报告第 9 章的订单修复请从[控制台](native-engineering-demo.md)进入。

按[根目录说明](../README.md#运行一次工程修复)构建。若已启动工程演示，直接打开[聊天页](http://127.0.0.1:18892/)。单独演示聊天时，在仓库根目录执行下列命令。

```bash
AIOS_OFFLINE_CHAT=1 ./rust/target/release/aiosd \
  --data-dir "$(mktemp -d)" --port 18892
```

`AIOS_OFFLINE_CHAT=1` 使用离线响应。聊天支持多轮上下文、知识库摘录、SSE 流式输出和取消。会话保存在数据目录。重启时复用同一目录即可检查已落盘对话，运行中的旧请求会显示中断。两个服务实例不能共用一个数据目录。

[自动检查](../tools/validate_native_chat.py)会启动新服务，验证多帧返回、取消、断连、超时、重启、落盘会话和请求冲突。

```bash
python3 -B tools/validate_native_chat.py rust/target/release/aiosd
```

需要外部模型时，关闭离线模式并在控制台显式选择配置。凭据由同目录的 `aios-model-service` 在内存中管理。服务退出后需重新配置。真实模型的计量与复核流程见[在线实验说明](../tools/live/README.md)。
