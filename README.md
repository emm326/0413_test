# E870 八节点加速度采集

本项目使用 ESP32-S3 节点采集 IIM-42352/IIM-42652 三轴加速度，通过 GNSS UTC/PPS 建立时间基准，再经 LoRa 将数据发送到 E870-L470LG12-O 网关。电脑端负责启停、ACK、CSV 保存和质量统计。

当前已完成节点 1003 和 1004 的双节点 60 秒接收验收：合计 240 包、5988 条样本，无序列缺口、重复包和重传。PPS同步上位机模式已按参考CSV格式生成逐传感器对齐文件，并通过 94/94 软件测试，尚待50/100 Hz双节点实机验收。Si5351 32.000 kHz 外部时钟固件已编译通过，但尚未烧录和实测。两台节点当前都使用传感器内部时钟，跨节点时间同步暂不合格。5 分钟稳定性、8 节点扩容、两小时稳定性和 100 Hz 尚未完成。

## 接收保存模式

- `原始节点时间`：保留节点上报的时间，默认模式。
- `PPS同步`：网关使用预约START时刻和逻辑样本序号生成统一时间轴，按50 Hz或100 Hz网格给每个传感器生成时间戳逐行相同的独立CSV。缺样保留空档，不补零。

PPS同步只修改上位机，不修改节点固件，不需要重新烧录节点。原始CSV始终保留；同步结果保存在 `pps_aligned/run_<run>/sensor<node>/<YYYYMMDD>/`，时间格式为 `YYYY/M/D HH:MM:SS.ffff`，加速度值不插值。命令行使用 `--sync-mode pps` 启用；可用 `--pps-gap-policy union` 保留全部逻辑序号，`--pps-wide` 额外生成宽表。

`manifest.json` 中的 `physical_sample_sync=false` 表示该模式只生成统一时间标签，不改变传感器的真实采样时刻。Si5351 外部时钟固件已实现，接入实际硬件后仍需独立验收物理同步。

## 项目入口

- [项目技术总文档](docs/PROJECT_MASTER.md)
- [当前计划和状态](PROJECT_PLAN.md)
- [启动上位机](启动E870上位机.cmd)

`docs/PROJECT_MASTER.md` 是唯一技术总文档，包含：

- 当前功能和器件说明
- 四套硬件组合与固定接线
- IIM42652 采样、FIFO 和时钟策略
- GNSS/PPS 时间基准
- LoRa 协议 v3 和五秒通信周期
- E870 网关配置和 ACK 时隙
- 编译、烧录、串口命令和质量验收方法
- 最新实测结果、已知限制和故障恢复步骤

## 快速开始

打开桌面软件：

```powershell
.\启动E870上位机.cmd
```

构建并烧录当前正式节点：

```powershell
$env:PLATFORMIO_DISABLE_TELEMETRY='1'
& "$env:USERPROFILE\.platformio\penv\Scripts\pio.exe" run -e eora_s3_400_iim42652_tx
& "$env:USERPROFILE\.platformio\penv\Scripts\pio.exe" run -e eora_s3_400_iim42652_tx -t upload --upload-port COM8
```

运行软件测试：

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

烧录前必须重新确认实际 COM 口，不能默认仍为 COM8。

## 工程目录

| 目录 | 用途 |
|---|---|
| `firmware/` | 节点固件、板级适配、传感器驱动和公共业务 |
| `host/` | E870 UDP、桌面软件、CSV 和质量报告 |
| `gateway/` | 网关配置模板和本地状态 |
| `tests/` | 协议、网关、桌面控制和固件仿真测试 |
| `minimal_six_wire_iim42652/` | 六线最小身份测试工程 |
| `tools/` | 节点号构建辅助 |
| `docs/` | 唯一项目技术总文档 |
| `tmp/` | 本机测试数据、日志、手册和临时文件；目录整体已忽略，但 `tmp/pdfs/` 仍有 3 张旧图片被 Git 跟踪 |

采集数据、日志、构建产物、虚拟环境和本地网关配置原则上不进入 Git。`tmp/` 整体已忽略，但 `tmp/pdfs/` 的 3 张旧图片当前仍在 Git 跟踪中；处理这些文件需要单独的清理确认。
