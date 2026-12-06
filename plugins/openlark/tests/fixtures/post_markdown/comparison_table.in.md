## 方案对比表

| 维度 | 方案 A | 方案 B | 表达式 | 链接 |
|---|---|---|---|---|
| 吞吐量 | `180 MB/s` | | `a\|b` | [报告](https://example.com/perf) |
| 延迟 | `0.08 ms` | `0.42 ms` | x \| y | |
| 内存 | 零拷贝快路径 | 每次全量复制 | | [说明](https://example.com/mem "详情") |
| 兼容性 | **CommonMark + GFM** | 仅正则[^1] | | |

<div>
补充说明：<span style="color:red">注意边界</span><br>第二行补充
</div>

值班邮箱：<ops@example.com>

![架构图](https://example.com/arch.png)

[^1]: 正则无法区分代码块里的管道符与正文表格。
