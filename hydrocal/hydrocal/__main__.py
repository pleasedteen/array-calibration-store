"""命令行入口。

两种等价启动方式（后者可在 -I 隔离模式下使用）：

    python -m hydrocal --data-dir <目录>
    python -I /path/to/hydrocal/hydrocal/__main__.py --data-dir <目录>
"""

import argparse
import os
import sys

if __package__ in (None, ""):
    # 直接以脚本路径运行（含 python -I 场景）：把包父目录补进 sys.path
    sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from hydrocal.server import serve  # noqa: E402


def main() -> int:
    parser = argparse.ArgumentParser(
        prog="hydrocal",
        description="HydroCal 水听器标定本地存储服务",
    )
    parser.add_argument("--data-dir", required=True, help="持久化数据目录")
    parser.add_argument("--host", default="127.0.0.1", help="绑定地址（默认本机回环）")
    parser.add_argument("--port", type=int, default=0, help="监听端口（0=自动分配）")
    args = parser.parse_args()
    return serve(args.data_dir, host=args.host, port=args.port)


if __name__ == "__main__":
    raise SystemExit(main())
