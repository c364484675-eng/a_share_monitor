from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from as_monitor.dashboard import DashboardHTTPServer, DashboardService
from as_monitor.intraday_hotnews import IntradayHotNewsCollector
from as_monitor.post_close_fetch import PostCloseReviewCollector


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run the local A-share dashboard.")
    parser.add_argument("--host", default="127.0.0.1", help="Host to bind.")
    parser.add_argument("--port", type=int, default=8765, help="Port to bind.")
    parser.add_argument(
        "--sector-type",
        choices=["concept", "industry"],
        default="industry",
        help="Default board universe shown in the dashboard.",
    )
    parser.add_argument("--top", type=int, default=8, help="Default number of boards shown.")
    parser.add_argument(
        "--password",
        default="",
        help="Access password (Basic Auth). REQUIRED when exposing to LAN/internet. "
        "Falls back to env DASHBOARD_PASSWORD.",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    service = DashboardService(
        review_collector=PostCloseReviewCollector(),
        intraday_collector=IntradayHotNewsCollector(),
    )
    auth_password = args.password or os.getenv("DASHBOARD_PASSWORD", "")
    server = DashboardHTTPServer(
        (args.host, args.port),
        service=service,
        default_sector_type=args.sector_type,
        default_top_n=args.top,
        auth_password=auth_password,
    )
    print(f"Dashboard running at http://{args.host}:{args.port}")
    if args.host == "0.0.0.0":
        if auth_password:
            print("[LAN/Public] 已开启访问密码保护 (Basic Auth)。")
        else:
            print("[WARNING] 绑定到 0.0.0.0 但未设密码! 局域网/公网任何人都能访问。建议加 --password。")
    print("Press Ctrl+C to stop.")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nStopping dashboard...")
    finally:
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
