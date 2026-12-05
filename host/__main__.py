import argparse
import time
from .configure_gateway import verify_gateway_file
from .gateway import GatewayServer


def main():
    parser = argparse.ArgumentParser(description="E870 加速度采集上位机（v3原始LoRa）")
    parser.add_argument("--bind", default="0.0.0.0")
    parser.add_argument("--port", type=int, default=1700)
    parser.add_argument("--output", default="data/e870")
    parser.add_argument("--nodes", default=",".join(str(n) for n in range(1001, 1009)))
    parser.add_argument(
        "--gateway-config",
        default="gateway/state/active.local.json",
        help="E870原始或已生成配置；用于验证470.3MHz下行范围",
    )
    parser.add_argument("--headless", action="store_true", help="仅接收和保存；默认打开桌面界面")
    parser.add_argument(
        "--sync-mode", choices=("raw", "pps"), default="raw",
        help="raw=原始节点时间；pps=PPS同步时间轴",
    )
    parser.add_argument(
        "--pps-output-root", default="",
        help="PPS对齐文件根目录；留空时为输出目录下的pps_aligned",
    )
    parser.add_argument(
        "--pps-capture-name", default="acceleration.csv",
        help="PPS单传感器文件名，默认acceleration.csv",
    )
    parser.add_argument(
        "--pps-timezone", default="Asia/Hong_Kong",
        help="PPS时间戳时区，默认Asia/Hong_Kong",
    )
    parser.add_argument(
        "--pps-gap-policy", choices=("intersection", "union"), default="intersection",
        help="缺样时取所有传感器共同序号，或保留全部序号并留空缺失字段",
    )
    parser.add_argument(
        "--pps-wide", action="store_true",
        help="除每个传感器单独文件外，再生成aligned_acceleration.csv宽表",
    )
    args = parser.parse_args()
    nodes = [int(n.strip()) for n in args.nodes.split(",")]
    pps_options = {
        "pps_output_root": args.pps_output_root or None,
        "pps_capture_name": args.pps_capture_name,
        "pps_timezone": args.pps_timezone,
        "pps_gap_policy": args.pps_gap_policy,
        "pps_write_wide": args.pps_wide,
    }
    try:
        tx_range_verified = verify_gateway_file(args.gateway_config)
    except (OSError, ValueError) as exc:
        print(f"配置文件读取失败，仅允许接收：{exc}", flush=True)
        tx_range_verified = False
    if not tx_range_verified:
        print(
            f"警告：{args.gateway_config} 未证明E870支持470.3MHz下行；仅允许接收，查询/开始/停止将被阻止。",
            flush=True,
        )
    if args.headless:
        server = GatewayServer(
            args.bind,
            args.port,
            args.output,
            nodes,
            lambda kind, p: print(kind, p, flush=True),
            tx_range_verified=tx_range_verified,
            sync_mode=args.sync_mode,
            pps_options=pps_options,
        )
        server.start()
        try:
            while True:
                time.sleep(0.5)
        except KeyboardInterrupt:
            pass
        finally:
            server.close()
    else:
        import tkinter as tk
        from .gui import App

        root = tk.Tk()
        App(
            root,
            args.bind,
            args.port,
            args.output,
            nodes,
            tx_range_verified=tx_range_verified,
            gateway_config=args.gateway_config,
            pps_options=pps_options,
        )
        root.mainloop()


if __name__ == "__main__":
    main()
