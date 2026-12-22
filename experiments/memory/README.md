# 共享上下文的内存占用

32 个进程同时读取一份 8 MiB 的上下文时，共享只读映射能节省多少内存？

系统测量在同一台测试主机上交替运行 Rust 逐进程复制和密封 memfd 共享映射，按比例分摊共享页，比较进程组总 PSS。

| 测量环境 | 逐进程复制 | 共享映射 | PSS 降幅 |
| --- | ---: | ---: | ---: |
| [测试主机首轮](../data/systems/repeat1/suite2/summary.json) | 428.48 MiB | 52.68 MiB | 87.70% |
| [测试主机复测](../data/systems/repeat2/suite2/summary.json) | 428.44 MiB | 52.64 MiB | 87.71% |
| [第二台测试主机](../data/systems/host2_repro/suite2/summary.json) | 433.86 MiB | 57.97 MiB | 86.64% |

三组测量均通过访问控制和内容摘要校验。[逐次记录](../data/systems/repeat1/suite2/runs.jsonl) · [补充内存表](memory.csv) · [读者数量对照](readers.csv)
