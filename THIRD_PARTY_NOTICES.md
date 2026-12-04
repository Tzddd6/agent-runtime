# 开源与第三方来源说明

2026-11-24，项目负责人在本会话明确选择MIT。根LICENSE适用于团队有权许可的自研代码和新增修改，不替换第三方许可、不对未知来源重新授权。历史冻结ZIP保持原样；此声明不声称历史每个归档文件已经完成来源核对。

| 来源 | 使用性质/范围 | 许可与处理 |
|---|---|---|
| agiresearch/AIOS，参考快照292d98f78c835499df18cdb6de6325bba1895862 | 分层内核、四类请求、SDK与管理器的架构参考；模块名相似不能直接证明代码来源 | 本地快照LICENSE仅2字节，无法从该文件确认明确许可；不把“公开GitHub仓库”当成任意复制授权。若实际借用具体源码，需队伍逐文件核对授权和归属 |
| Cerebrum、LSFS、A-Mem、LiteCUA论文 | 思路参考与本项目受限实现 | 论文引用不是对源码的许可；不宣称完整复现或官方兼容 |
| KaTeX 0.19.1 | runtime/static/vendor/katex下JS/CSS/字体 | 保留目录内MIT LICENSE及原版权说明；根MIT不覆盖其归属 |
| Python、PyMuPDF、Pillow、Poppler/pdftotext | 运行环境或可选文档解析依赖，未把其包文件纳入自研源码 | 各自适用原许可证；部署/再分发前核对所用版本许可，不能由根MIT概括 |
| dsh-guizang-design | 界面风格参考 | 参考入口https://github.com/op7418/dsh-guizang-design；若实际复制素材/代码，需记录具体文件和许可 |
| BFCL、HumanEval、MBPP、AgentBench、tau2-bench | 任务/评测参考，当前代码含适配与实验 | 基准源码/数据各有原许可；自写适配不等于官方结果，不重新许可上游数据 |

来源审核责任：团队应逐模块确认设计参考、局部借用或第三方直接分发，补齐实际作者和文件映射。本文件不虚构授权审查完成记录。核心模块头保留原docstring，并链接到本说明；vendor不做批量重写。

## Rust 原生扩展的依赖

`rust/Cargo.lock` 记录以下 crate 的确切版本及源码包校验和。工作区的 MIT 许可仅适用于项目自研代码。

| Crate | 用途 | 上游许可（SPDX） |
|---|---|---|
| pyo3、pyo3-ffi、pyo3-build-config、pyo3-macros、pyo3-macros-backend | CPython 稳定 ABI 绑定、平台配置与扩展模块宏 | MIT OR Apache-2.0 |
| libc、once_cell、heck、proc-macro2、quote、syn | 系统类型、一次性初始化与编译期宏展开 | MIT OR Apache-2.0 |
| portable-atomic | 目标平台的原子操作支持 | Apache-2.0 OR MIT |
| target-lexicon | 构建时识别目标平台 | Apache-2.0 WITH LLVM-exception |
| unicode-ident | 宏解析使用的 Unicode 标识符属性表 | (MIT OR Apache-2.0) AND Unicode-3.0 |

`unicode-ident 1.0.27` 采用 MIT 分支，Unicode 标识符属性表同时适用 Unicode-3.0。两份上游版权及许可声明均随仓库提供。[MIT 许可原文](rust/licenses/unicode-ident-1.0.27/LICENSE-MIT) · [Unicode 许可原文](rust/licenses/unicode-ident-1.0.27/LICENSE-UNICODE)

`target-lexicon 0.13.6` 的上游 Apache 许可附有 LLVM 例外。[target-lexicon 许可原文](https://docs.rs/crate/target-lexicon/0.13.6/source/LICENSE)

Python 构建工具 maturin 按 MIT OR Apache-2.0 授权。其版本约束见 `rust/pyproject.toml`。[maturin 上游](https://github.com/PyO3/maturin)

## Phase 1 锁定的 Rust 依赖

下表来自 Cargo.lock 与 cargo metadata，含各平台及属性测试依赖。对于含多个可选许可的 crate，采用 MIT 或 Apache-2.0 分支。两个纯 Zlib 依赖按上游条款分发。

| 上游许可表达式 | 锁定的 crate |
|---|---|
| `(MIT OR Apache-2.0) AND Unicode-3.0` | `unicode-ident 1.0.27` |
| `0BSD OR MIT OR Apache-2.0` | `adler2 2.0.1` |
| `Apache-2.0 OR MIT` | `autocfg 1.5.1`, `equivalent 1.0.3`, `fastrand 2.5.0`, `indexmap 2.14.2`, `pin-project-lite 0.2.18`, `portable-atomic 1.15.0`, `uuid 1.29.3` |
| `Apache-2.0 WITH LLVM-exception` | `target-lexicon 0.13.6` |
| `Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT` | `linux-raw-sys 0.12.1`, `rustix 1.1.6` |
| `BSD-3-Clause OR Apache-2.0` | `moxcms 0.8.1`, `pxfm 0.1.30` |
| `MIT` | `bytes 1.12.2`, `dashmap 6.2.1`, `generic-array 0.14.7`, `libsqlite3-sys 0.35.0`, `quick-xml 0.38.4`, `redox_syscall 0.5.18`, `rusqlite 0.37.0`, `simd-adler32 0.3.10` |
| `MIT` | `slab 0.4.12`, `zip 4.6.1`, `zmij 1.0.23` |
| `MIT OR Apache-2.0` | `arbitrary 1.5.0`, `bitflags 2.13.2`, `block-buffer 0.10.4`, `bumpalo 3.20.4`, `cc 1.12.0`, `cfg-if 1.0.5`, `chacha20 0.10.2`, `cpufeatures 0.2.17` |
| `MIT OR Apache-2.0` | `cpufeatures 0.3.1`, `crc32fast 1.5.6`, `crossbeam-utils 0.8.23`, `crypto-common 0.1.7`, `derive_arbitrary 1.5.0`, `digest 0.10.7`, `errno 0.3.15`, `fdeflate 0.3.7` |
| `MIT OR Apache-2.0` | `find-msvc-tools 0.1.16`, `flate2 1.1.11`, `futures-core 0.3.34`, `futures-task 0.3.34`, `futures-util 0.3.34`, `getrandom 0.4.3`, `hashbrown 0.14.5`, `hashbrown 0.15.5` |
| `MIT OR Apache-2.0` | `hashbrown 0.17.2`, `hashlink 0.10.0`, `heck 0.5.0`, `image 0.25.10`, `image-webp 0.2.5`, `itoa 1.0.19`, `js-sys 0.3.107`, `libc 0.2.191` |
| `MIT OR Apache-2.0` | `lock_api 0.4.14`, `num-traits 0.2.19`, `once_cell 1.21.4`, `parking_lot_core 0.9.12`, `pkg-config 0.3.34`, `png 0.18.1`, `proc-macro2 1.0.107`, `proptest 1.12.0` |
| `MIT OR Apache-2.0` | `pyo3 0.29.3`, `pyo3-build-config 0.29.3`, `pyo3-ffi 0.29.3`, `pyo3-macros 0.29.3`, `pyo3-macros-backend 0.29.3`, `quote 1.0.47`, `rand 0.10.4`, `rand_core 0.10.1` |
| `MIT OR Apache-2.0` | `rand_xorshift 0.5.0`, `regex 1.13.2`, `regex-automata 0.4.19`, `regex-syntax 0.8.12`, `rustversion 1.0.23`, `scopeguard 1.2.0`, `serde 1.0.229`, `serde_core 1.0.229` |
| `MIT OR Apache-2.0` | `serde_derive 1.0.229`, `serde_json 1.0.154`, `sha2 0.10.9`, `shlex 2.0.1`, `smallvec 1.16.6`, `syn 2.0.119`, `syn 3.0.10`, `tempfile 3.27.0` |
| `MIT OR Apache-2.0` | `typenum 1.20.1`, `unarray 0.1.4`, `wasm-bindgen 0.2.130`, `wasm-bindgen-macro 0.2.130`, `wasm-bindgen-macro-support 0.2.130`, `wasm-bindgen-shared 0.2.130`, `windows-link 0.2.1`, `windows-sys 0.61.2` |
| `MIT OR Apache-2.0 OR LGPL-2.1-or-later` | `r-efi 6.0.0` |
| `MIT OR Apache-2.0 OR Zlib` | `zune-core 0.5.4`, `zune-jpeg 0.5.15` |
| `MIT OR Zlib OR Apache-2.0` | `miniz_oxide 0.8.9`, `miniz_oxide 0.9.1` |
| `MIT/Apache-2.0` | `core_detect 1.0.0`, `fallible-iterator 0.3.0`, `fallible-streaming-iterator 0.1.9`, `quick-error 2.0.1`, `vcpkg 0.2.15`, `version_check 0.9.5` |
| `Unlicense OR MIT` | `aho-corasick 1.1.5`, `byteorder-lite 0.1.0`, `memchr 2.8.3` |
| `Zlib` | `foldhash 0.1.5`, `zlib-rs 0.6.9` |
| `Zlib OR Apache-2.0 OR MIT` | `bytemuck 1.25.2` |

Zlib 许可原文见 [foldhash 0.1.5](rust/licenses/foldhash-0.1.5/LICENSE) 和 [zlib-rs 0.6.9](rust/licenses/zlib-rs-0.6.9/LICENSE)。`libsqlite3-sys` 承载的 SQLite 数据库引擎源码由上游贡献给公有领域。[SQLite 上游版权声明](https://www.sqlite.org/copyright.html)

## Phase 2 调度器、工作流与 Criterion 的新增依赖

合并锁文件含 149 个 crates.io 软件包。相较 Phase 1 的 114 个包，新增下表的 35 个版本，原有版本及校验和均一致。表中的路径相对于对应版本的 crate 根目录。“常规或构建”包含目标平台可选的依赖关系，“开发或基准”表示仅通过工作区测试或微基准到达。许可表达式照录上游 Cargo 清单，发布时采用“选用许可”列所列分支。各包所选分支的版权声明及许可原文可离线查阅。[Phase 2 第三方许可原文](rust/licenses/phase2-dependencies.txt)

| 软件包与版本 | 依赖类别 | 上游许可表达式 | 选用许可 | 上游文件 |
|---|---|---|---|---|
| `anes 0.1.6` | 开发或基准 | `MIT OR Apache-2.0` | MIT | [上游 LICENSE-MIT](https://raw.githubusercontent.com/zrzka/anes-rs/378ac7461ecac29fde9e10df7b08359d1315a9ad/LICENSE-MIT)、`README.md` |
| `anstyle 1.0.14` | 开发或基准 | `MIT OR Apache-2.0` | MIT | `LICENSE-MIT` |
| `cast 0.3.0` | 开发或基准 | `MIT OR Apache-2.0` | MIT | `LICENSE-MIT` |
| `ciborium 0.2.2` | 开发或基准 | `Apache-2.0` | Apache-2.0 | `LICENSE` |
| `ciborium-io 0.2.2` | 开发或基准 | `Apache-2.0` | Apache-2.0 | `LICENSE` |
| `ciborium-ll 0.2.2` | 开发或基准 | `Apache-2.0` | Apache-2.0 | `LICENSE` |
| `clap 4.6.10` | 开发或基准 | `MIT OR Apache-2.0` | MIT | `LICENSE-MIT` |
| `clap_builder 4.6.10` | 开发或基准 | `MIT OR Apache-2.0` | MIT | `LICENSE-MIT` |
| `clap_lex 1.1.2` | 开发或基准 | `MIT OR Apache-2.0` | MIT | `LICENSE-MIT` |
| `criterion 0.5.1` | 开发或基准 | `Apache-2.0 OR MIT` | MIT | `LICENSE-MIT` |
| `criterion-plot 0.5.0` | 开发或基准 | `MIT/Apache-2.0` | MIT | `LICENSE-MIT` |
| `crunchy 0.2.4` | 开发或基准 | `MIT` | MIT | `LICENSE` |
| `either 1.19.0` | 开发或基准 | `MIT OR Apache-2.0` | MIT | `LICENSE-MIT` |
| `flume 0.11.1` | 常规或构建 | `Apache-2.0/MIT` | MIT | `LICENSE-MIT` |
| `futures-sink 0.3.34` | 常规或构建 | `MIT OR Apache-2.0` | MIT | `LICENSE-MIT` |
| `getrandom 0.2.17` | 常规或构建 | `MIT OR Apache-2.0` | MIT | `LICENSE-MIT` |
| `half 2.7.1` | 开发或基准 | `MIT OR Apache-2.0` | MIT | `LICENSE-MIT` |
| `hermit-abi 0.5.3` | 开发或基准 | `MIT OR Apache-2.0` | MIT | `LICENSE-MIT` |
| `is-terminal 0.4.17` | 开发或基准 | `MIT` | MIT | `LICENSE-MIT`, `LICENSE-MIT-atty` |
| `itertools 0.10.5` | 开发或基准 | `MIT/Apache-2.0` | MIT | `LICENSE-MIT` |
| `nanorand 0.7.0` | 常规或构建 | `Zlib` | Zlib | `LICENSE.md` |
| `oorandom 11.1.5` | 开发或基准 | `MIT` | MIT | `LICENSE-MIT` |
| `parking_lot 0.12.5` | 常规或构建 | `MIT OR Apache-2.0` | MIT | `LICENSE-MIT` |
| `same-file 1.0.6` | 开发或基准 | `Unlicense/MIT` | MIT | `LICENSE-MIT`, `COPYING` |
| `spin 0.9.9` | 常规或构建 | `MIT` | MIT | `LICENSE` |
| `thiserror 2.0.21` | 常规或构建 | `MIT OR Apache-2.0` | MIT | `LICENSE-MIT` |
| `thiserror-impl 2.0.21` | 常规或构建 | `MIT OR Apache-2.0` | MIT | `LICENSE-MIT` |
| `tinytemplate 1.2.1` | 开发或基准 | `Apache-2.0 OR MIT` | MIT | `LICENSE-MIT` |
| `tokio 1.54.1` | 常规或构建 | `MIT` | MIT | `LICENSE` |
| `tokio-macros 2.7.2` | 常规或构建 | `MIT` | MIT | `LICENSE` |
| `walkdir 2.5.1` | 开发或基准 | `Unlicense/MIT` | MIT | `LICENSE-MIT`, `COPYING` |
| `wasi 0.11.1+wasi-snapshot-preview1` | 常规或构建 | `Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT` | MIT | `LICENSE-MIT` |
| `winapi-util 0.1.11` | 开发或基准 | `Unlicense OR MIT` | MIT | `LICENSE-MIT`, `COPYING` |
| `zerocopy 0.8.66` | 开发或基准 | `BSD-2-Clause OR Apache-2.0 OR MIT` | MIT | `LICENSE-MIT` |
| `zerocopy-derive 0.8.66` | 开发或基准 | `BSD-2-Clause OR Apache-2.0 OR MIT` | MIT | `LICENSE-MIT` |

`anes 0.1.6` 的发布包通过 README 指向许可文件。归档中的 MIT 原文来自该包记录的上游提交 `378ac7461ecac29fde9e10df7b08359d1315a9ad`，并附有 README 的贡献者版权说明。`is-terminal 0.4.17` 同时保留 atty 的 MIT 声明。

`clap_builder` 的 `vec-map` 片段与 `spin` 的屏障实现保留 Rust Project Developers 的原始归属。`flume` 的测试文件另含 Rust 标准库测试及 Go 测试的来源说明。随源码分发这些测试时保留文件头。离线许可原文中附 Go 的 BSD-3-Clause 与专利授权文本。[Go LICENSE](https://github.com/golang/go/blob/go1.21.0/LICENSE) [Go PATENTS](https://github.com/golang/go/blob/go1.21.0/PATENTS)

<!-- BEGIN Rust crate license inventory (generated by tools/package_offline_release.py) -->
| Crate | 版本 | 上游许可（SPDX 原文） | 本项目选择 | 随附许可文本 |
|---|---|---|---|---|
| adler2 | 2.0.1 | 0BSD OR MIT OR Apache-2.0 | MIT | rust/licenses/adler2-2.0.1/LICENSE-0BSD<br>rust/licenses/adler2-2.0.1/LICENSE-APACHE<br>rust/licenses/adler2-2.0.1/LICENSE-MIT |
| aho-corasick | 1.1.5 | Unlicense OR MIT | MIT | rust/licenses/aho-corasick-1.1.5/COPYING<br>rust/licenses/aho-corasick-1.1.5/LICENSE-MIT<br>rust/licenses/aho-corasick-1.1.5/UNLICENSE |
| anes | 0.1.6 | MIT OR Apache-2.0 | MIT | rust/licenses/anes-0.1.6/LICENSE-MIT<br>rust/licenses/anes-0.1.6/LICENSE-APACHE |
| anstyle | 1.0.14 | MIT OR Apache-2.0 | MIT | rust/licenses/anstyle-1.0.14/LICENSE-APACHE<br>rust/licenses/anstyle-1.0.14/LICENSE-MIT |
| arbitrary | 1.5.0 | MIT OR Apache-2.0 | MIT | rust/licenses/arbitrary-1.5.0/LICENSE-APACHE<br>rust/licenses/arbitrary-1.5.0/LICENSE-MIT |
| arc-swap | 1.9.5 | MIT OR Apache-2.0 | MIT | rust/licenses/arc-swap-1.9.5/LICENSE-APACHE<br>rust/licenses/arc-swap-1.9.5/LICENSE-MIT |
| atomic-waker | 1.1.2 | Apache-2.0 OR MIT | MIT | rust/licenses/atomic-waker-1.1.2/LICENSE-APACHE<br>rust/licenses/atomic-waker-1.1.2/LICENSE-MIT<br>rust/licenses/atomic-waker-1.1.2/LICENSE-THIRD-PARTY |
| autocfg | 1.5.1 | Apache-2.0 OR MIT | MIT | rust/licenses/autocfg-1.5.1/LICENSE-APACHE<br>rust/licenses/autocfg-1.5.1/LICENSE-MIT |
| axum | 0.8.9 | MIT | MIT | rust/licenses/axum-0.8.9/LICENSE |
| axum-core | 0.5.6 | MIT | MIT | rust/licenses/axum-core-0.5.6/LICENSE |
| base64 | 0.22.1 | MIT OR Apache-2.0 | MIT | rust/licenses/base64-0.22.1/LICENSE-APACHE<br>rust/licenses/base64-0.22.1/LICENSE-MIT |
| base64 | 0.23.1 | MIT OR Apache-2.0 | MIT | rust/licenses/base64-0.23.1/LICENSE-APACHE<br>rust/licenses/base64-0.23.1/LICENSE-MIT |
| bitflags | 2.13.2 | MIT OR Apache-2.0 | MIT | rust/licenses/bitflags-2.13.2/LICENSE-APACHE<br>rust/licenses/bitflags-2.13.2/LICENSE-MIT |
| block-buffer | 0.10.4 | MIT OR Apache-2.0 | MIT | rust/licenses/block-buffer-0.10.4/LICENSE-APACHE<br>rust/licenses/block-buffer-0.10.4/LICENSE-MIT |
| bumpalo | 3.20.4 | MIT OR Apache-2.0 | MIT | rust/licenses/bumpalo-3.20.4/LICENSE-APACHE<br>rust/licenses/bumpalo-3.20.4/LICENSE-MIT |
| bytemuck | 1.25.2 | Zlib OR Apache-2.0 OR MIT | MIT | rust/licenses/bytemuck-1.25.2/LICENSE-APACHE<br>rust/licenses/bytemuck-1.25.2/LICENSE-MIT<br>rust/licenses/bytemuck-1.25.2/LICENSE-ZLIB |
| byteorder-lite | 0.1.0 | Unlicense OR MIT | MIT | rust/licenses/byteorder-lite-0.1.0/LICENSE-MIT<br>rust/licenses/byteorder-lite-0.1.0/UNLICENSE |
| bytes | 1.12.2 | MIT | MIT | rust/licenses/bytes-1.12.2/LICENSE |
| cast | 0.3.0 | MIT OR Apache-2.0 | MIT | rust/licenses/cast-0.3.0/LICENSE-APACHE<br>rust/licenses/cast-0.3.0/LICENSE-MIT |
| cc | 1.12.0 | MIT OR Apache-2.0 | MIT | rust/licenses/cc-1.12.0/LICENSE-APACHE<br>rust/licenses/cc-1.12.0/LICENSE-MIT |
| cfg-if | 1.0.5 | MIT OR Apache-2.0 | MIT | rust/licenses/cfg-if-1.0.5/LICENSE-APACHE<br>rust/licenses/cfg-if-1.0.5/LICENSE-MIT |
| cfg_aliases | 0.2.2 | MIT | MIT | rust/licenses/cfg_aliases-0.2.2/LICENSE |
| chacha20 | 0.10.2 | MIT OR Apache-2.0 | MIT | rust/licenses/chacha20-0.10.2/LICENSE-APACHE<br>rust/licenses/chacha20-0.10.2/LICENSE-MIT |
| ciborium | 0.2.2 | Apache-2.0 | Apache-2.0 | rust/licenses/ciborium-0.2.2/LICENSE |
| ciborium-io | 0.2.2 | Apache-2.0 | Apache-2.0 | rust/licenses/ciborium-io-0.2.2/LICENSE |
| ciborium-ll | 0.2.2 | Apache-2.0 | Apache-2.0 | rust/licenses/ciborium-ll-0.2.2/LICENSE |
| clap | 4.6.10 | MIT OR Apache-2.0 | MIT | rust/licenses/clap-4.6.10/LICENSE-APACHE<br>rust/licenses/clap-4.6.10/LICENSE-MIT |
| clap_builder | 4.6.10 | MIT OR Apache-2.0 | MIT | rust/licenses/clap_builder-4.6.10/LICENSE-APACHE<br>rust/licenses/clap_builder-4.6.10/LICENSE-MIT |
| clap_lex | 1.1.2 | MIT OR Apache-2.0 | MIT | rust/licenses/clap_lex-1.1.2/LICENSE-APACHE<br>rust/licenses/clap_lex-1.1.2/LICENSE-MIT |
| core-foundation | 0.10.1 | MIT OR Apache-2.0 | MIT | rust/licenses/core-foundation-0.10.1/LICENSE-APACHE<br>rust/licenses/core-foundation-0.10.1/LICENSE-MIT |
| core-foundation-sys | 0.8.7 | MIT OR Apache-2.0 | MIT | rust/licenses/core-foundation-sys-0.8.7/LICENSE-APACHE<br>rust/licenses/core-foundation-sys-0.8.7/LICENSE-MIT |
| core_detect | 1.0.0 | MIT OR Apache-2.0 | MIT | rust/licenses/core_detect-1.0.0/LICENSE-APACHE<br>rust/licenses/core_detect-1.0.0/LICENSE-MIT |
| cpufeatures | 0.2.17 | MIT OR Apache-2.0 | MIT | rust/licenses/cpufeatures-0.2.17/LICENSE-APACHE<br>rust/licenses/cpufeatures-0.2.17/LICENSE-MIT |
| cpufeatures | 0.3.1 | MIT OR Apache-2.0 | MIT | rust/licenses/cpufeatures-0.3.1/LICENSE-APACHE<br>rust/licenses/cpufeatures-0.3.1/LICENSE-MIT |
| crc32fast | 1.5.6 | MIT OR Apache-2.0 | MIT | rust/licenses/crc32fast-1.5.6/LICENSE-APACHE<br>rust/licenses/crc32fast-1.5.6/LICENSE-MIT |
| criterion | 0.5.1 | Apache-2.0 OR MIT | MIT | rust/licenses/criterion-0.5.1/LICENSE-APACHE<br>rust/licenses/criterion-0.5.1/LICENSE-MIT |
| criterion-plot | 0.5.0 | MIT OR Apache-2.0 | MIT | rust/licenses/criterion-plot-0.5.0/LICENSE-APACHE<br>rust/licenses/criterion-plot-0.5.0/LICENSE-MIT |
| crossbeam-utils | 0.8.23 | MIT OR Apache-2.0 | MIT | rust/licenses/crossbeam-utils-0.8.23/LICENSE-APACHE<br>rust/licenses/crossbeam-utils-0.8.23/LICENSE-MIT |
| crunchy | 0.2.4 | MIT | MIT | rust/licenses/crunchy-0.2.4/LICENSE |
| crypto-common | 0.1.7 | MIT OR Apache-2.0 | MIT | rust/licenses/crypto-common-0.1.7/LICENSE-APACHE<br>rust/licenses/crypto-common-0.1.7/LICENSE-MIT |
| dashmap | 6.2.1 | MIT | MIT | rust/licenses/dashmap-6.2.1/LICENSE |
| derive_arbitrary | 1.5.0 | MIT OR Apache-2.0 | MIT | rust/licenses/derive_arbitrary-1.5.0/LICENSE-APACHE<br>rust/licenses/derive_arbitrary-1.5.0/LICENSE-MIT |
| digest | 0.10.7 | MIT OR Apache-2.0 | MIT | rust/licenses/digest-0.10.7/LICENSE-APACHE<br>rust/licenses/digest-0.10.7/LICENSE-MIT |
| displaydoc | 0.2.7 | MIT OR Apache-2.0 | MIT | rust/licenses/displaydoc-0.2.7/LICENSE-APACHE<br>rust/licenses/displaydoc-0.2.7/LICENSE-MIT |
| either | 1.19.0 | MIT OR Apache-2.0 | MIT | rust/licenses/either-1.19.0/LICENSE-APACHE<br>rust/licenses/either-1.19.0/LICENSE-MIT |
| encoding_rs | 0.8.44 | (Apache-2.0 OR MIT) AND BSD-3-Clause | MIT AND BSD-3-Clause | rust/licenses/encoding_rs-0.8.44/COPYRIGHT<br>rust/licenses/encoding_rs-0.8.44/LICENSE-APACHE<br>rust/licenses/encoding_rs-0.8.44/LICENSE-MIT<br>rust/licenses/encoding_rs-0.8.44/LICENSE-WHATWG |
| equivalent | 1.0.3 | Apache-2.0 OR MIT | MIT | rust/licenses/equivalent-1.0.3/LICENSE-APACHE<br>rust/licenses/equivalent-1.0.3/LICENSE-MIT |
| errno | 0.3.15 | MIT OR Apache-2.0 | MIT | rust/licenses/errno-0.3.15/LICENSE-APACHE<br>rust/licenses/errno-0.3.15/LICENSE-MIT |
| fallible-iterator | 0.3.0 | MIT OR Apache-2.0 | MIT | rust/licenses/fallible-iterator-0.3.0/LICENSE-APACHE<br>rust/licenses/fallible-iterator-0.3.0/LICENSE-MIT |
| fallible-streaming-iterator | 0.1.9 | MIT OR Apache-2.0 | MIT | rust/licenses/fallible-streaming-iterator-0.1.9/LICENSE-APACHE<br>rust/licenses/fallible-streaming-iterator-0.1.9/LICENSE-MIT |
| fastrand | 2.5.0 | Apache-2.0 OR MIT | MIT | rust/licenses/fastrand-2.5.0/LICENSE-APACHE<br>rust/licenses/fastrand-2.5.0/LICENSE-MIT |
| fdeflate | 0.3.7 | MIT OR Apache-2.0 | MIT | rust/licenses/fdeflate-0.3.7/LICENSE-APACHE<br>rust/licenses/fdeflate-0.3.7/LICENSE-MIT |
| find-msvc-tools | 0.1.16 | MIT OR Apache-2.0 | MIT | rust/licenses/find-msvc-tools-0.1.16/LICENSE-APACHE<br>rust/licenses/find-msvc-tools-0.1.16/LICENSE-MIT |
| flate2 | 1.1.11 | MIT OR Apache-2.0 | MIT | rust/licenses/flate2-1.1.11/LICENSE-APACHE<br>rust/licenses/flate2-1.1.11/LICENSE-MIT |
| flume | 0.11.1 | Apache-2.0 OR MIT | MIT | rust/licenses/flume-0.11.1/LICENSE-APACHE<br>rust/licenses/flume-0.11.1/LICENSE-MIT |
| fnv | 1.0.7 | Apache-2.0 OR MIT | MIT | rust/licenses/fnv-1.0.7/LICENSE-APACHE<br>rust/licenses/fnv-1.0.7/LICENSE-MIT |
| foldhash | 0.1.5 | Zlib | Zlib | rust/licenses/foldhash-0.1.5/LICENSE |
| form_urlencoded | 1.2.3 | MIT OR Apache-2.0 | MIT | rust/licenses/form_urlencoded-1.2.3/LICENSE-APACHE<br>rust/licenses/form_urlencoded-1.2.3/LICENSE-MIT |
| futures-channel | 0.3.34 | MIT OR Apache-2.0 | MIT | rust/licenses/futures-channel-0.3.34/LICENSE-APACHE<br>rust/licenses/futures-channel-0.3.34/LICENSE-MIT |
| futures-core | 0.3.34 | MIT OR Apache-2.0 | MIT | rust/licenses/futures-core-0.3.34/LICENSE-APACHE<br>rust/licenses/futures-core-0.3.34/LICENSE-MIT |
| futures-sink | 0.3.34 | MIT OR Apache-2.0 | MIT | rust/licenses/futures-sink-0.3.34/LICENSE-APACHE<br>rust/licenses/futures-sink-0.3.34/LICENSE-MIT |
| futures-task | 0.3.34 | MIT OR Apache-2.0 | MIT | rust/licenses/futures-task-0.3.34/LICENSE-APACHE<br>rust/licenses/futures-task-0.3.34/LICENSE-MIT |
| futures-util | 0.3.34 | MIT OR Apache-2.0 | MIT | rust/licenses/futures-util-0.3.34/LICENSE-APACHE<br>rust/licenses/futures-util-0.3.34/LICENSE-MIT |
| generic-array | 0.14.7 | MIT | MIT | rust/licenses/generic-array-0.14.7/LICENSE |
| getrandom | 0.2.17 | MIT OR Apache-2.0 | MIT | rust/licenses/getrandom-0.2.17/LICENSE-APACHE<br>rust/licenses/getrandom-0.2.17/LICENSE-MIT |
| getrandom | 0.4.3 | MIT OR Apache-2.0 | MIT | rust/licenses/getrandom-0.4.3/LICENSE-APACHE<br>rust/licenses/getrandom-0.4.3/LICENSE-MIT |
| h2 | 0.4.21 | MIT | MIT | rust/licenses/h2-0.4.21/LICENSE |
| half | 2.7.1 | MIT OR Apache-2.0 | MIT | rust/licenses/half-2.7.1/LICENSE-APACHE<br>rust/licenses/half-2.7.1/LICENSE-MIT |
| hashbrown | 0.14.5 | MIT OR Apache-2.0 | MIT | rust/licenses/hashbrown-0.14.5/LICENSE-APACHE<br>rust/licenses/hashbrown-0.14.5/LICENSE-MIT |
| hashbrown | 0.15.5 | MIT OR Apache-2.0 | MIT | rust/licenses/hashbrown-0.15.5/LICENSE-APACHE<br>rust/licenses/hashbrown-0.15.5/LICENSE-MIT |
| hashbrown | 0.17.2 | MIT OR Apache-2.0 | MIT | rust/licenses/hashbrown-0.17.2/LICENSE-APACHE<br>rust/licenses/hashbrown-0.17.2/LICENSE-MIT |
| hashlink | 0.10.0 | MIT OR Apache-2.0 | MIT | rust/licenses/hashlink-0.10.0/LICENSE-APACHE<br>rust/licenses/hashlink-0.10.0/LICENSE-MIT |
| heck | 0.5.0 | MIT OR Apache-2.0 | MIT | rust/licenses/heck-0.5.0/LICENSE-APACHE<br>rust/licenses/heck-0.5.0/LICENSE-MIT |
| hermit-abi | 0.5.3 | MIT OR Apache-2.0 | MIT | rust/licenses/hermit-abi-0.5.3/LICENSE-APACHE<br>rust/licenses/hermit-abi-0.5.3/LICENSE-MIT |
| http | 1.6.0 | MIT OR Apache-2.0 | MIT | rust/licenses/http-1.6.0/LICENSE-APACHE<br>rust/licenses/http-1.6.0/LICENSE-MIT |
| http-body | 1.1.0 | MIT | MIT | rust/licenses/http-body-1.1.0/LICENSE |
| http-body-util | 0.1.5 | MIT | MIT | rust/licenses/http-body-util-0.1.5/LICENSE |
| httparse | 1.10.1 | MIT OR Apache-2.0 | MIT | rust/licenses/httparse-1.10.1/LICENSE-APACHE<br>rust/licenses/httparse-1.10.1/LICENSE-MIT |
| httpdate | 1.0.3 | MIT OR Apache-2.0 | MIT | rust/licenses/httpdate-1.0.3/LICENSE-APACHE<br>rust/licenses/httpdate-1.0.3/LICENSE-MIT |
| hyper | 1.13.0 | MIT | MIT | rust/licenses/hyper-1.13.0/LICENSE |
| hyper-rustls | 0.27.10 | Apache-2.0 OR ISC OR MIT | MIT | rust/licenses/hyper-rustls-0.27.10/LICENSE-APACHE<br>rust/licenses/hyper-rustls-0.27.10/LICENSE-ISC<br>rust/licenses/hyper-rustls-0.27.10/LICENSE-MIT |
| hyper-util | 0.1.21 | MIT | MIT | rust/licenses/hyper-util-0.1.21/LICENSE |
| icu_collections | 2.4.0 | Unicode-3.0 | Unicode-3.0 | rust/licenses/icu_collections-2.4.0/LICENSE |
| icu_locale_core | 2.4.0 | Unicode-3.0 | Unicode-3.0 | rust/licenses/icu_locale_core-2.4.0/LICENSE |
| icu_normalizer | 2.4.0 | Unicode-3.0 | Unicode-3.0 | rust/licenses/icu_normalizer-2.4.0/LICENSE |
| icu_normalizer_data | 2.4.0 | Unicode-3.0 | Unicode-3.0 | rust/licenses/icu_normalizer_data-2.4.0/LICENSE |
| icu_properties | 2.4.0 | Unicode-3.0 | Unicode-3.0 | rust/licenses/icu_properties-2.4.0/LICENSE |
| icu_properties_data | 2.4.0 | Unicode-3.0 | Unicode-3.0 | rust/licenses/icu_properties_data-2.4.0/LICENSE |
| icu_provider | 2.4.0 | Unicode-3.0 | Unicode-3.0 | rust/licenses/icu_provider-2.4.0/LICENSE |
| idna | 1.1.0 | MIT OR Apache-2.0 | MIT | rust/licenses/idna-1.1.0/LICENSE-APACHE<br>rust/licenses/idna-1.1.0/LICENSE-MIT |
| idna_adapter | 1.2.2 | Apache-2.0 OR MIT | MIT | rust/licenses/idna_adapter-1.2.2/LICENSE-APACHE<br>rust/licenses/idna_adapter-1.2.2/LICENSE-MIT |
| image | 0.25.10 | MIT OR Apache-2.0 | MIT | rust/licenses/image-0.25.10/LICENSE-APACHE<br>rust/licenses/image-0.25.10/LICENSE-MIT |
| image-webp | 0.2.5 | MIT OR Apache-2.0 | MIT | rust/licenses/image-webp-0.2.5/LICENSE-APACHE<br>rust/licenses/image-webp-0.2.5/LICENSE-MIT |
| indexmap | 2.14.2 | Apache-2.0 OR MIT | MIT | rust/licenses/indexmap-2.14.2/LICENSE-APACHE<br>rust/licenses/indexmap-2.14.2/LICENSE-MIT |
| ipnet | 2.12.3 | MIT OR Apache-2.0 | MIT | rust/licenses/ipnet-2.12.3/LICENSE-APACHE<br>rust/licenses/ipnet-2.12.3/LICENSE-MIT |
| is-terminal | 0.4.17 | MIT | MIT | rust/licenses/is-terminal-0.4.17/LICENSE-MIT<br>rust/licenses/is-terminal-0.4.17/LICENSE-MIT-atty |
| itertools | 0.10.5 | MIT OR Apache-2.0 | MIT | rust/licenses/itertools-0.10.5/LICENSE-APACHE<br>rust/licenses/itertools-0.10.5/LICENSE-MIT |
| itoa | 1.0.19 | MIT OR Apache-2.0 | MIT | rust/licenses/itoa-1.0.19/LICENSE-APACHE<br>rust/licenses/itoa-1.0.19/LICENSE-MIT |
| js-sys | 0.3.107 | MIT OR Apache-2.0 | MIT | rust/licenses/js-sys-0.3.107/LICENSE-APACHE<br>rust/licenses/js-sys-0.3.107/LICENSE-MIT |
| libc | 0.2.191 | MIT OR Apache-2.0 | MIT | rust/licenses/libc-0.2.191/LICENSE-APACHE<br>rust/licenses/libc-0.2.191/LICENSE-MIT |
| libsqlite3-sys | 0.35.0 | MIT | MIT | rust/licenses/libsqlite3-sys-0.35.0/LICENSE |
| linux-raw-sys | 0.12.1 | Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT | MIT | rust/licenses/linux-raw-sys-0.12.1/COPYRIGHT<br>rust/licenses/linux-raw-sys-0.12.1/LICENSE-APACHE<br>rust/licenses/linux-raw-sys-0.12.1/LICENSE-Apache-2.0_WITH_LLVM-exception<br>rust/licenses/linux-raw-sys-0.12.1/LICENSE-MIT |
| litemap | 0.8.3 | Unicode-3.0 | Unicode-3.0 | rust/licenses/litemap-0.8.3/LICENSE |
| lock_api | 0.4.14 | MIT OR Apache-2.0 | MIT | rust/licenses/lock_api-0.4.14/LICENSE-APACHE<br>rust/licenses/lock_api-0.4.14/LICENSE-MIT |
| log | 0.4.35 | MIT OR Apache-2.0 | MIT | rust/licenses/log-0.4.35/LICENSE-APACHE<br>rust/licenses/log-0.4.35/LICENSE-MIT |
| lru-slab | 0.1.3 | MIT OR Apache-2.0 OR Zlib | MIT | rust/licenses/lru-slab-0.1.3/LICENSE-APACHE<br>rust/licenses/lru-slab-0.1.3/LICENSE-MIT<br>rust/licenses/lru-slab-0.1.3/LICENSE-ZLIB |
| matchit | 0.8.4 | MIT AND BSD-3-Clause | MIT AND BSD-3-Clause | rust/licenses/matchit-0.8.4/LICENSE<br>rust/licenses/matchit-0.8.4/LICENSE.httprouter |
| memchr | 2.8.3 | Unlicense OR MIT | MIT | rust/licenses/memchr-2.8.3/COPYING<br>rust/licenses/memchr-2.8.3/LICENSE-MIT<br>rust/licenses/memchr-2.8.3/UNLICENSE |
| mime | 0.3.18 | MIT OR Apache-2.0 | MIT | rust/licenses/mime-0.3.18/LICENSE-APACHE<br>rust/licenses/mime-0.3.18/LICENSE-MIT |
| miniz_oxide | 0.8.9 | MIT OR Zlib OR Apache-2.0 | MIT | rust/licenses/miniz_oxide-0.8.9/LICENSE<br>rust/licenses/miniz_oxide-0.8.9/LICENSE-APACHE.md<br>rust/licenses/miniz_oxide-0.8.9/LICENSE-MIT.md<br>rust/licenses/miniz_oxide-0.8.9/LICENSE-ZLIB.md |
| miniz_oxide | 0.9.1 | MIT OR Zlib OR Apache-2.0 | MIT | rust/licenses/miniz_oxide-0.9.1/LICENSE<br>rust/licenses/miniz_oxide-0.9.1/LICENSE-APACHE.md<br>rust/licenses/miniz_oxide-0.9.1/LICENSE-MIT.md<br>rust/licenses/miniz_oxide-0.9.1/LICENSE-ZLIB.md |
| mio | 1.2.5 | MIT | MIT | rust/licenses/mio-1.2.5/LICENSE |
| moxcms | 0.8.1 | BSD-3-Clause OR Apache-2.0 | Apache-2.0 | rust/licenses/moxcms-0.8.1/LICENSE-APACHE.md<br>rust/licenses/moxcms-0.8.1/LICENSE.md |
| multiversion_no_op | 1.0.0 | Apache-2.0 OR MIT | MIT | rust/licenses/multiversion_no_op-1.0.0/COPYRIGHT<br>rust/licenses/multiversion_no_op-1.0.0/LICENSE-APACHE<br>rust/licenses/multiversion_no_op-1.0.0/LICENSE-MIT |
| nanorand | 0.7.0 | Zlib | Zlib | rust/licenses/nanorand-0.7.0/LICENSE.md |
| nix | 0.29.0 | MIT | MIT | rust/licenses/nix-0.29.0/LICENSE |
| num-traits | 0.2.19 | MIT OR Apache-2.0 | MIT | rust/licenses/num-traits-0.2.19/LICENSE-APACHE<br>rust/licenses/num-traits-0.2.19/LICENSE-MIT |
| once_cell | 1.21.4 | MIT OR Apache-2.0 | MIT | rust/licenses/once_cell-1.21.4/LICENSE-APACHE<br>rust/licenses/once_cell-1.21.4/LICENSE-MIT |
| oorandom | 11.1.5 | MIT | MIT | rust/licenses/oorandom-11.1.5/LICENSE-MIT |
| openssl-probe | 0.2.2 | MIT OR Apache-2.0 | MIT | rust/licenses/openssl-probe-0.2.2/LICENSE-APACHE<br>rust/licenses/openssl-probe-0.2.2/LICENSE-MIT |
| parking_lot | 0.12.5 | MIT OR Apache-2.0 | MIT | rust/licenses/parking_lot-0.12.5/LICENSE-APACHE<br>rust/licenses/parking_lot-0.12.5/LICENSE-MIT |
| parking_lot_core | 0.9.12 | MIT OR Apache-2.0 | MIT | rust/licenses/parking_lot_core-0.9.12/LICENSE-APACHE<br>rust/licenses/parking_lot_core-0.9.12/LICENSE-MIT |
| percent-encoding | 2.3.2 | MIT OR Apache-2.0 | MIT | rust/licenses/percent-encoding-2.3.2/LICENSE-APACHE<br>rust/licenses/percent-encoding-2.3.2/LICENSE-MIT |
| pin-project-lite | 0.2.18 | Apache-2.0 OR MIT | MIT | rust/licenses/pin-project-lite-0.2.18/LICENSE-APACHE<br>rust/licenses/pin-project-lite-0.2.18/LICENSE-MIT |
| pkg-config | 0.3.34 | MIT OR Apache-2.0 | MIT | rust/licenses/pkg-config-0.3.34/LICENSE-APACHE<br>rust/licenses/pkg-config-0.3.34/LICENSE-MIT |
| png | 0.18.1 | MIT OR Apache-2.0 | MIT | rust/licenses/png-0.18.1/LICENSE-APACHE<br>rust/licenses/png-0.18.1/LICENSE-MIT |
| portable-atomic | 1.15.0 | Apache-2.0 OR MIT | MIT | rust/licenses/portable-atomic-1.15.0/LICENSE-APACHE<br>rust/licenses/portable-atomic-1.15.0/LICENSE-MIT |
| potential_utf | 0.1.6 | Unicode-3.0 | Unicode-3.0 | rust/licenses/potential_utf-0.1.6/LICENSE |
| proc-macro2 | 1.0.107 | MIT OR Apache-2.0 | MIT | rust/licenses/proc-macro2-1.0.107/LICENSE-APACHE<br>rust/licenses/proc-macro2-1.0.107/LICENSE-MIT |
| proptest | 1.12.0 | MIT OR Apache-2.0 | MIT | rust/licenses/proptest-1.12.0/LICENSE-APACHE<br>rust/licenses/proptest-1.12.0/LICENSE-MIT |
| pxfm | 0.1.30 | BSD-3-Clause OR Apache-2.0 | Apache-2.0 | rust/licenses/pxfm-0.1.30/LICENSE-APACHE.md<br>rust/licenses/pxfm-0.1.30/LICENSE.md |
| pyo3 | 0.29.3 | MIT OR Apache-2.0 | MIT | rust/licenses/pyo3-0.29.3/LICENSE-APACHE<br>rust/licenses/pyo3-0.29.3/LICENSE-MIT |
| pyo3-build-config | 0.29.3 | MIT OR Apache-2.0 | MIT | rust/licenses/pyo3-build-config-0.29.3/LICENSE-APACHE<br>rust/licenses/pyo3-build-config-0.29.3/LICENSE-MIT |
| pyo3-ffi | 0.29.3 | MIT OR Apache-2.0 | MIT | rust/licenses/pyo3-ffi-0.29.3/LICENSE-APACHE<br>rust/licenses/pyo3-ffi-0.29.3/LICENSE-MIT |
| pyo3-macros | 0.29.3 | MIT OR Apache-2.0 | MIT | rust/licenses/pyo3-macros-0.29.3/LICENSE-APACHE<br>rust/licenses/pyo3-macros-0.29.3/LICENSE-MIT |
| pyo3-macros-backend | 0.29.3 | MIT OR Apache-2.0 | MIT | rust/licenses/pyo3-macros-backend-0.29.3/LICENSE-APACHE<br>rust/licenses/pyo3-macros-backend-0.29.3/LICENSE-MIT |
| quick-error | 2.0.1 | MIT OR Apache-2.0 | MIT | rust/licenses/quick-error-2.0.1/LICENSE-APACHE<br>rust/licenses/quick-error-2.0.1/LICENSE-MIT |
| quick-xml | 0.38.4 | MIT | MIT | rust/licenses/quick-xml-0.38.4/LICENSE-MIT.md |
| quinn | 0.11.12 | MIT OR Apache-2.0 | MIT | rust/licenses/quinn-0.11.12/LICENSE-APACHE<br>rust/licenses/quinn-0.11.12/LICENSE-MIT |
| quinn-proto | 0.11.19 | MIT OR Apache-2.0 | MIT | rust/licenses/quinn-proto-0.11.19/LICENSE-APACHE<br>rust/licenses/quinn-proto-0.11.19/LICENSE-MIT |
| quinn-udp | 0.5.16 | MIT OR Apache-2.0 | MIT | rust/licenses/quinn-udp-0.5.16/LICENSE-APACHE<br>rust/licenses/quinn-udp-0.5.16/LICENSE-MIT |
| quote | 1.0.47 | MIT OR Apache-2.0 | MIT | rust/licenses/quote-1.0.47/LICENSE-APACHE<br>rust/licenses/quote-1.0.47/LICENSE-MIT |
| r-efi | 6.0.0 | MIT OR Apache-2.0 OR LGPL-2.1-or-later | MIT | rust/licenses/r-efi-6.0.0/AUTHORS |
| rand | 0.10.4 | MIT OR Apache-2.0 | MIT | rust/licenses/rand-0.10.4/COPYRIGHT<br>rust/licenses/rand-0.10.4/LICENSE-APACHE<br>rust/licenses/rand-0.10.4/LICENSE-MIT |
| rand_core | 0.10.1 | MIT OR Apache-2.0 | MIT | rust/licenses/rand_core-0.10.1/COPYRIGHT<br>rust/licenses/rand_core-0.10.1/LICENSE-APACHE<br>rust/licenses/rand_core-0.10.1/LICENSE-MIT |
| rand_pcg | 0.10.3 | MIT OR Apache-2.0 | MIT | rust/licenses/rand_pcg-0.10.3/COPYRIGHT<br>rust/licenses/rand_pcg-0.10.3/LICENSE-APACHE<br>rust/licenses/rand_pcg-0.10.3/LICENSE-MIT |
| rand_xorshift | 0.5.0 | MIT OR Apache-2.0 | MIT | rust/licenses/rand_xorshift-0.5.0/COPYRIGHT<br>rust/licenses/rand_xorshift-0.5.0/LICENSE-APACHE<br>rust/licenses/rand_xorshift-0.5.0/LICENSE-MIT |
| redox_syscall | 0.5.18 | MIT | MIT | rust/licenses/redox_syscall-0.5.18/LICENSE |
| regex | 1.13.2 | MIT OR Apache-2.0 | MIT | rust/licenses/regex-1.13.2/LICENSE-APACHE<br>rust/licenses/regex-1.13.2/LICENSE-MIT |
| regex-automata | 0.4.19 | MIT OR Apache-2.0 | MIT | rust/licenses/regex-automata-0.4.19/LICENSE-APACHE<br>rust/licenses/regex-automata-0.4.19/LICENSE-MIT |
| regex-syntax | 0.8.12 | MIT OR Apache-2.0 | MIT | rust/licenses/regex-syntax-0.8.12/LICENSE-APACHE<br>rust/licenses/regex-syntax-0.8.12/LICENSE-MIT |
| reqwest | 0.12.28 | MIT OR Apache-2.0 | MIT | rust/licenses/reqwest-0.12.28/LICENSE-APACHE<br>rust/licenses/reqwest-0.12.28/LICENSE-MIT |
| ring | 0.17.14 | Apache-2.0 AND ISC | Apache-2.0 AND ISC | rust/licenses/ring-0.17.14/LICENSE<br>rust/licenses/ring-0.17.14/LICENSE-BoringSSL<br>rust/licenses/ring-0.17.14/LICENSE-other-bits |
| rusqlite | 0.37.0 | MIT | MIT | rust/licenses/rusqlite-0.37.0/LICENSE |
| rustc-hash | 2.1.3 | Apache-2.0 OR MIT | MIT | rust/licenses/rustc-hash-2.1.3/LICENSE-APACHE<br>rust/licenses/rustc-hash-2.1.3/LICENSE-MIT |
| rustix | 1.1.6 | Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT | MIT | rust/licenses/rustix-1.1.6/COPYRIGHT<br>rust/licenses/rustix-1.1.6/LICENSE-APACHE<br>rust/licenses/rustix-1.1.6/LICENSE-Apache-2.0_WITH_LLVM-exception<br>rust/licenses/rustix-1.1.6/LICENSE-MIT |
| rustls | 0.23.46 | Apache-2.0 OR ISC OR MIT | MIT | rust/licenses/rustls-0.23.46/LICENSE-APACHE<br>rust/licenses/rustls-0.23.46/LICENSE-ISC<br>rust/licenses/rustls-0.23.46/LICENSE-MIT |
| rustls-native-certs | 0.8.5 | Apache-2.0 OR ISC OR MIT | MIT | rust/licenses/rustls-native-certs-0.8.5/LICENSE<br>rust/licenses/rustls-native-certs-0.8.5/LICENSE-APACHE<br>rust/licenses/rustls-native-certs-0.8.5/LICENSE-ISC<br>rust/licenses/rustls-native-certs-0.8.5/LICENSE-MIT |
| rustls-pki-types | 1.16.0 | MIT OR Apache-2.0 | MIT | rust/licenses/rustls-pki-types-1.16.0/LICENSE-APACHE<br>rust/licenses/rustls-pki-types-1.16.0/LICENSE-MIT |
| rustls-webpki | 0.103.17 | ISC | ISC | rust/licenses/rustls-webpki-0.103.17/LICENSE |
| rustversion | 1.0.23 | MIT OR Apache-2.0 | MIT | rust/licenses/rustversion-1.0.23/LICENSE-APACHE<br>rust/licenses/rustversion-1.0.23/LICENSE-MIT |
| ryu | 1.0.23 | Apache-2.0 OR BSL-1.0 | Apache-2.0 | rust/licenses/ryu-1.0.23/LICENSE-APACHE<br>rust/licenses/ryu-1.0.23/LICENSE-BOOST |
| same-file | 1.0.6 | Unlicense OR MIT | MIT | rust/licenses/same-file-1.0.6/COPYING<br>rust/licenses/same-file-1.0.6/LICENSE-MIT<br>rust/licenses/same-file-1.0.6/UNLICENSE |
| schannel | 0.1.30 | MIT | MIT | rust/licenses/schannel-0.1.30/LICENSE.md |
| scopeguard | 1.2.0 | MIT OR Apache-2.0 | MIT | rust/licenses/scopeguard-1.2.0/LICENSE-APACHE<br>rust/licenses/scopeguard-1.2.0/LICENSE-MIT |
| security-framework | 3.7.0 | MIT OR Apache-2.0 | MIT | rust/licenses/security-framework-3.7.0/LICENSE-APACHE<br>rust/licenses/security-framework-3.7.0/LICENSE-MIT |
| security-framework-sys | 2.17.0 | MIT OR Apache-2.0 | MIT | rust/licenses/security-framework-sys-2.17.0/LICENSE-APACHE<br>rust/licenses/security-framework-sys-2.17.0/LICENSE-MIT |
| serde | 1.0.229 | MIT OR Apache-2.0 | MIT | rust/licenses/serde-1.0.229/LICENSE-APACHE<br>rust/licenses/serde-1.0.229/LICENSE-MIT |
| serde_core | 1.0.229 | MIT OR Apache-2.0 | MIT | rust/licenses/serde_core-1.0.229/LICENSE-APACHE<br>rust/licenses/serde_core-1.0.229/LICENSE-MIT |
| serde_derive | 1.0.229 | MIT OR Apache-2.0 | MIT | rust/licenses/serde_derive-1.0.229/LICENSE-APACHE<br>rust/licenses/serde_derive-1.0.229/LICENSE-MIT |
| serde_json | 1.0.154 | MIT OR Apache-2.0 | MIT | rust/licenses/serde_json-1.0.154/LICENSE-APACHE<br>rust/licenses/serde_json-1.0.154/LICENSE-MIT |
| serde_path_to_error | 0.1.20 | MIT OR Apache-2.0 | MIT | rust/licenses/serde_path_to_error-0.1.20/LICENSE-APACHE<br>rust/licenses/serde_path_to_error-0.1.20/LICENSE-MIT |
| serde_urlencoded | 0.7.1 | MIT OR Apache-2.0 | MIT | rust/licenses/serde_urlencoded-0.7.1/LICENSE-APACHE<br>rust/licenses/serde_urlencoded-0.7.1/LICENSE-MIT |
| sha2 | 0.10.9 | MIT OR Apache-2.0 | MIT | rust/licenses/sha2-0.10.9/LICENSE-APACHE<br>rust/licenses/sha2-0.10.9/LICENSE-MIT |
| shlex | 2.0.1 | MIT OR Apache-2.0 | MIT | rust/licenses/shlex-2.0.1/LICENSE-APACHE<br>rust/licenses/shlex-2.0.1/LICENSE-MIT |
| signal-hook-registry | 1.4.8 | MIT OR Apache-2.0 | MIT | rust/licenses/signal-hook-registry-1.4.8/LICENSE-APACHE<br>rust/licenses/signal-hook-registry-1.4.8/LICENSE-MIT |
| simd-adler32 | 0.3.10 | MIT | MIT | rust/licenses/simd-adler32-0.3.10/LICENSE.md |
| simdutf8 | 0.1.5 | MIT OR Apache-2.0 | MIT | rust/licenses/simdutf8-0.1.5/LICENSE-Apache<br>rust/licenses/simdutf8-0.1.5/LICENSE-MIT |
| slab | 0.4.12 | MIT | MIT | rust/licenses/slab-0.4.12/LICENSE |
| smallvec | 1.16.6 | MIT OR Apache-2.0 | MIT | rust/licenses/smallvec-1.16.6/LICENSE-APACHE<br>rust/licenses/smallvec-1.16.6/LICENSE-MIT |
| socket2 | 0.6.5 | MIT OR Apache-2.0 | MIT | rust/licenses/socket2-0.6.5/LICENSE-APACHE<br>rust/licenses/socket2-0.6.5/LICENSE-MIT |
| spin | 0.9.9 | MIT | MIT | rust/licenses/spin-0.9.9/LICENSE |
| stable_deref_trait | 1.2.1 | MIT OR Apache-2.0 | MIT | rust/licenses/stable_deref_trait-1.2.1/LICENSE-APACHE<br>rust/licenses/stable_deref_trait-1.2.1/LICENSE-MIT |
| subtle | 2.6.1 | BSD-3-Clause | BSD-3-Clause | rust/licenses/subtle-2.6.1/LICENSE |
| syn | 2.0.119 | MIT OR Apache-2.0 | MIT | rust/licenses/syn-2.0.119/LICENSE-APACHE<br>rust/licenses/syn-2.0.119/LICENSE-MIT |
| syn | 3.0.10 | MIT OR Apache-2.0 | MIT | rust/licenses/syn-3.0.10/LICENSE-APACHE<br>rust/licenses/syn-3.0.10/LICENSE-MIT |
| sync_wrapper | 1.0.2 | Apache-2.0 | Apache-2.0 | rust/licenses/sync_wrapper-1.0.2/LICENSE |
| synstructure | 0.14.0 | MIT | MIT | rust/licenses/synstructure-0.14.0/LICENSE |
| target-lexicon | 0.13.6 | Apache-2.0 WITH LLVM-exception | Apache-2.0 WITH LLVM-exception | rust/licenses/target-lexicon-0.13.6/LICENSE |
| tempfile | 3.27.0 | MIT OR Apache-2.0 | MIT | rust/licenses/tempfile-3.27.0/LICENSE-APACHE<br>rust/licenses/tempfile-3.27.0/LICENSE-MIT |
| thiserror | 2.0.21 | MIT OR Apache-2.0 | MIT | rust/licenses/thiserror-2.0.21/LICENSE-APACHE<br>rust/licenses/thiserror-2.0.21/LICENSE-MIT |
| thiserror-impl | 2.0.21 | MIT OR Apache-2.0 | MIT | rust/licenses/thiserror-impl-2.0.21/LICENSE-APACHE<br>rust/licenses/thiserror-impl-2.0.21/LICENSE-MIT |
| tinystr | 0.8.5 | Unicode-3.0 | Unicode-3.0 | rust/licenses/tinystr-0.8.5/LICENSE |
| tinytemplate | 1.2.1 | Apache-2.0 OR MIT | MIT | rust/licenses/tinytemplate-1.2.1/LICENSE-APACHE<br>rust/licenses/tinytemplate-1.2.1/LICENSE-MIT |
| tinyvec | 1.13.3 | Zlib OR Apache-2.0 OR MIT | MIT | rust/licenses/tinyvec-1.13.3/LICENSE-APACHE.md<br>rust/licenses/tinyvec-1.13.3/LICENSE-MIT.md<br>rust/licenses/tinyvec-1.13.3/LICENSE-ZLIB.md |
| tokio | 1.54.1 | MIT | MIT | rust/licenses/tokio-1.54.1/LICENSE |
| tokio-macros | 2.7.2 | MIT | MIT | rust/licenses/tokio-macros-2.7.2/LICENSE |
| tokio-rustls | 0.26.6 | MIT OR Apache-2.0 | MIT | rust/licenses/tokio-rustls-0.26.6/LICENSE-APACHE<br>rust/licenses/tokio-rustls-0.26.6/LICENSE-MIT |
| tokio-stream | 0.1.19 | MIT | MIT | rust/licenses/tokio-stream-0.1.19/LICENSE |
| tokio-util | 0.7.20 | MIT | MIT | rust/licenses/tokio-util-0.7.20/LICENSE |
| tower | 0.5.3 | MIT | MIT | rust/licenses/tower-0.5.3/LICENSE |
| tower-http | 0.6.11 | MIT | MIT | rust/licenses/tower-http-0.6.11/LICENSE |
| tower-layer | 0.3.3 | MIT | MIT | rust/licenses/tower-layer-0.3.3/LICENSE |
| tower-service | 0.3.3 | MIT | MIT | rust/licenses/tower-service-0.3.3/LICENSE |
| tracing | 0.1.44 | MIT | MIT | rust/licenses/tracing-0.1.44/LICENSE |
| tracing-attributes | 0.1.31 | MIT | MIT | rust/licenses/tracing-attributes-0.1.31/LICENSE |
| tracing-core | 0.1.36 | MIT | MIT | rust/licenses/tracing-core-0.1.36/LICENSE |
| try-lock | 0.2.5 | MIT | MIT | rust/licenses/try-lock-0.2.5/LICENSE |
| typenum | 1.20.1 | MIT OR Apache-2.0 | MIT | rust/licenses/typenum-1.20.1/LICENSE<br>rust/licenses/typenum-1.20.1/LICENSE-APACHE<br>rust/licenses/typenum-1.20.1/LICENSE-MIT |
| unarray | 0.1.4 | MIT OR Apache-2.0 | MIT | rust/licenses/unarray-0.1.4/LICENSE-APACHE<br>rust/licenses/unarray-0.1.4/LICENSE-MIT |
| unicode-ident | 1.0.27 | (MIT OR Apache-2.0) AND Unicode-3.0 | MIT AND Unicode-3.0 | rust/licenses/unicode-ident-1.0.27/LICENSE-APACHE<br>rust/licenses/unicode-ident-1.0.27/LICENSE-MIT<br>rust/licenses/unicode-ident-1.0.27/LICENSE-UNICODE |
| untrusted | 0.9.0 | ISC | ISC | rust/licenses/untrusted-0.9.0/LICENSE.txt |
| url | 2.5.9 | MIT OR Apache-2.0 | MIT | rust/licenses/url-2.5.9/LICENSE-APACHE<br>rust/licenses/url-2.5.9/LICENSE-MIT |
| utf8_iter | 1.1.0 | Apache-2.0 OR MIT | MIT | rust/licenses/utf8_iter-1.1.0/COPYRIGHT<br>rust/licenses/utf8_iter-1.1.0/LICENSE-APACHE<br>rust/licenses/utf8_iter-1.1.0/LICENSE-MIT |
| utf_types | 1.0.0 | Apache-2.0 OR MIT | MIT | rust/licenses/utf_types-1.0.0/COPYRIGHT<br>rust/licenses/utf_types-1.0.0/LICENSE-APACHE<br>rust/licenses/utf_types-1.0.0/LICENSE-MIT |
| uuid | 1.29.3 | Apache-2.0 OR MIT | MIT | rust/licenses/uuid-1.29.3/LICENSE-APACHE<br>rust/licenses/uuid-1.29.3/LICENSE-MIT |
| vcpkg | 0.2.15 | MIT OR Apache-2.0 | MIT | rust/licenses/vcpkg-0.2.15/LICENSE-APACHE<br>rust/licenses/vcpkg-0.2.15/LICENSE-MIT |
| version_check | 0.9.5 | MIT OR Apache-2.0 | MIT | rust/licenses/version_check-0.9.5/LICENSE-APACHE<br>rust/licenses/version_check-0.9.5/LICENSE-MIT |
| walkdir | 2.5.1 | Unlicense OR MIT | MIT | rust/licenses/walkdir-2.5.1/COPYING<br>rust/licenses/walkdir-2.5.1/LICENSE-MIT<br>rust/licenses/walkdir-2.5.1/UNLICENSE |
| want | 0.3.2 | MIT | MIT | rust/licenses/want-0.3.2/LICENSE |
| wasi | 0.11.1+wasi-snapshot-preview1 | Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT | MIT | rust/licenses/wasi-0.11.1+wasi-snapshot-preview1/LICENSE-APACHE<br>rust/licenses/wasi-0.11.1+wasi-snapshot-preview1/LICENSE-Apache-2.0_WITH_LLVM-exception<br>rust/licenses/wasi-0.11.1+wasi-snapshot-preview1/LICENSE-MIT |
| wasm-bindgen | 0.2.130 | MIT OR Apache-2.0 | MIT | rust/licenses/wasm-bindgen-0.2.130/LICENSE-APACHE<br>rust/licenses/wasm-bindgen-0.2.130/LICENSE-MIT |
| wasm-bindgen-futures | 0.4.80 | MIT OR Apache-2.0 | MIT | rust/licenses/wasm-bindgen-futures-0.4.80/LICENSE-APACHE<br>rust/licenses/wasm-bindgen-futures-0.4.80/LICENSE-MIT |
| wasm-bindgen-macro | 0.2.130 | MIT OR Apache-2.0 | MIT | rust/licenses/wasm-bindgen-macro-0.2.130/LICENSE-APACHE<br>rust/licenses/wasm-bindgen-macro-0.2.130/LICENSE-MIT |
| wasm-bindgen-macro-support | 0.2.130 | MIT OR Apache-2.0 | MIT | rust/licenses/wasm-bindgen-macro-support-0.2.130/LICENSE-APACHE<br>rust/licenses/wasm-bindgen-macro-support-0.2.130/LICENSE-MIT |
| wasm-bindgen-shared | 0.2.130 | MIT OR Apache-2.0 | MIT | rust/licenses/wasm-bindgen-shared-0.2.130/LICENSE-APACHE<br>rust/licenses/wasm-bindgen-shared-0.2.130/LICENSE-MIT |
| web-sys | 0.3.107 | MIT OR Apache-2.0 | MIT | rust/licenses/web-sys-0.3.107/LICENSE-APACHE<br>rust/licenses/web-sys-0.3.107/LICENSE-MIT |
| web-time | 1.1.0 | MIT OR Apache-2.0 | MIT | rust/licenses/web-time-1.1.0/LICENSE-APACHE<br>rust/licenses/web-time-1.1.0/LICENSE-MIT |
| winapi-util | 0.1.11 | Unlicense OR MIT | MIT | rust/licenses/winapi-util-0.1.11/COPYING<br>rust/licenses/winapi-util-0.1.11/LICENSE-MIT<br>rust/licenses/winapi-util-0.1.11/UNLICENSE |
| windows-link | 0.2.1 | MIT OR Apache-2.0 | MIT | rust/licenses/windows-link-0.2.1/license-apache-2.0<br>rust/licenses/windows-link-0.2.1/license-mit |
| windows-sys | 0.52.0 | MIT OR Apache-2.0 | MIT | rust/licenses/windows-sys-0.52.0/license-apache-2.0<br>rust/licenses/windows-sys-0.52.0/license-mit |
| windows-sys | 0.59.0 | MIT OR Apache-2.0 | MIT | rust/licenses/windows-sys-0.59.0/license-apache-2.0<br>rust/licenses/windows-sys-0.59.0/license-mit |
| windows-sys | 0.61.2 | MIT OR Apache-2.0 | MIT | rust/licenses/windows-sys-0.61.2/license-apache-2.0<br>rust/licenses/windows-sys-0.61.2/license-mit |
| windows-targets | 0.52.6 | MIT OR Apache-2.0 | MIT | rust/licenses/windows-targets-0.52.6/license-apache-2.0<br>rust/licenses/windows-targets-0.52.6/license-mit |
| windows_aarch64_gnullvm | 0.52.6 | MIT OR Apache-2.0 | MIT | rust/licenses/windows_aarch64_gnullvm-0.52.6/license-apache-2.0<br>rust/licenses/windows_aarch64_gnullvm-0.52.6/license-mit |
| windows_aarch64_msvc | 0.52.6 | MIT OR Apache-2.0 | MIT | rust/licenses/windows_aarch64_msvc-0.52.6/license-apache-2.0<br>rust/licenses/windows_aarch64_msvc-0.52.6/license-mit |
| windows_i686_gnu | 0.52.6 | MIT OR Apache-2.0 | MIT | rust/licenses/windows_i686_gnu-0.52.6/license-apache-2.0<br>rust/licenses/windows_i686_gnu-0.52.6/license-mit |
| windows_i686_gnullvm | 0.52.6 | MIT OR Apache-2.0 | MIT | rust/licenses/windows_i686_gnullvm-0.52.6/license-apache-2.0<br>rust/licenses/windows_i686_gnullvm-0.52.6/license-mit |
| windows_i686_msvc | 0.52.6 | MIT OR Apache-2.0 | MIT | rust/licenses/windows_i686_msvc-0.52.6/license-apache-2.0<br>rust/licenses/windows_i686_msvc-0.52.6/license-mit |
| windows_x86_64_gnu | 0.52.6 | MIT OR Apache-2.0 | MIT | rust/licenses/windows_x86_64_gnu-0.52.6/license-apache-2.0<br>rust/licenses/windows_x86_64_gnu-0.52.6/license-mit |
| windows_x86_64_gnullvm | 0.52.6 | MIT OR Apache-2.0 | MIT | rust/licenses/windows_x86_64_gnullvm-0.52.6/license-apache-2.0<br>rust/licenses/windows_x86_64_gnullvm-0.52.6/license-mit |
| windows_x86_64_msvc | 0.52.6 | MIT OR Apache-2.0 | MIT | rust/licenses/windows_x86_64_msvc-0.52.6/license-apache-2.0<br>rust/licenses/windows_x86_64_msvc-0.52.6/license-mit |
| writeable | 0.6.4 | Unicode-3.0 | Unicode-3.0 | rust/licenses/writeable-0.6.4/LICENSE |
| yoke | 0.8.4 | Unicode-3.0 | Unicode-3.0 | rust/licenses/yoke-0.8.4/LICENSE |
| yoke-derive | 0.8.4 | Unicode-3.0 | Unicode-3.0 | rust/licenses/yoke-derive-0.8.4/LICENSE |
| zerocopy | 0.8.66 | BSD-2-Clause OR Apache-2.0 OR MIT | MIT | rust/licenses/zerocopy-0.8.66/LICENSE-APACHE<br>rust/licenses/zerocopy-0.8.66/LICENSE-BSD<br>rust/licenses/zerocopy-0.8.66/LICENSE-MIT |
| zerocopy-derive | 0.8.66 | BSD-2-Clause OR Apache-2.0 OR MIT | MIT | rust/licenses/zerocopy-derive-0.8.66/LICENSE-APACHE<br>rust/licenses/zerocopy-derive-0.8.66/LICENSE-BSD<br>rust/licenses/zerocopy-derive-0.8.66/LICENSE-MIT |
| zerofrom | 0.1.8 | Unicode-3.0 | Unicode-3.0 | rust/licenses/zerofrom-0.1.8/LICENSE |
| zerofrom-derive | 0.1.8 | Unicode-3.0 | Unicode-3.0 | rust/licenses/zerofrom-derive-0.1.8/LICENSE |
| zeroize | 1.9.2 | Apache-2.0 OR MIT | MIT | rust/licenses/zeroize-1.9.2/LICENSE-APACHE<br>rust/licenses/zeroize-1.9.2/LICENSE-MIT |
| zerotrie | 0.2.5 | Unicode-3.0 | Unicode-3.0 | rust/licenses/zerotrie-0.2.5/LICENSE |
| zerovec | 0.11.9 | Unicode-3.0 | Unicode-3.0 | rust/licenses/zerovec-0.11.9/LICENSE |
| zerovec-derive | 0.11.7 | Unicode-3.0 | Unicode-3.0 | rust/licenses/zerovec-derive-0.11.7/LICENSE |
| zip | 4.6.1 | MIT | MIT | rust/licenses/zip-4.6.1/LICENSE |
| zlib-rs | 0.6.9 | Zlib | Zlib | rust/licenses/zlib-rs-0.6.9/LICENSE |
| zmij | 1.0.23 | MIT | MIT | rust/licenses/zmij-1.0.23/LICENSE-MIT |
| zune-core | 0.5.4 | MIT OR Apache-2.0 OR Zlib | MIT | rust/licenses/zune-core-0.5.4/LICENSE-APACHE<br>rust/licenses/zune-core-0.5.4/LICENSE-MIT<br>rust/licenses/zune-core-0.5.4/LICENSE-ZLIB |
| zune-jpeg | 0.5.15 | MIT OR Apache-2.0 OR Zlib | MIT | rust/licenses/zune-jpeg-0.5.15/LICENSE-APACHE<br>rust/licenses/zune-jpeg-0.5.15/LICENSE-MIT<br>rust/licenses/zune-jpeg-0.5.15/LICENSE-ZLIB |
<!-- END Rust crate license inventory -->
