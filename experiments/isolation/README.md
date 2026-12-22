# 沙箱与访问撤销

运行时能否限制工具访问范围，并让已经持有共享上下文的进程停止读取？

- **架构对照**　[文件与网络探针](../comparison/data/nn_v4_4_arch/exp2_e2e_order_service/exp2_probes.json)尝试越界读、越界写和 TCP 外连。VIEG 与 LangGraph 加固组均拦截三项操作，原生组允许三项操作。三组均允许工作区内合法访问。
- **应用批量**　[撤销活跃租约](../data/applications/nn_v3/repo_repair_app/runtime_probes.json)后，访问控制表中的授权失效，运行时终止绑定的读者进程并确认原 PID 消失。
- **系统测量**　[200 个结构化探针和 100 个模糊探针](../data/systems/repeat1/suite4/part_c_200_probes.json)均遭拒绝，观测到的逃逸和跨租户泄漏均为 0。[第二台测试主机](../data/systems/host2_repro/suite4/part_d_overhead.json)交替测试沙箱开关，耗时中位数从 55.26 ms 增至 58.94 ms，增幅 6.65%。
