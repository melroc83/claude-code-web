#!/usr/bin/env python3
"""
GCP Data Platform Log Monitor
Fetches ERROR/CRITICAL logs from agentic-dai, analyzes them with Claude,
and sends an email report when issues are found.

Usage:
    python monitor.py [--interval 30] [--lookback 60] [--model claude-sonnet-4-6] [--once]

Environment variables (via .env file):
    GCP_PROJECT_ID, GOOGLE_APPLICATION_CREDENTIALS,
    ANTHROPIC_API_KEY, SMTP_HOST, SMTP_PORT, SMTP_USER, SMTP_PASSWORD,
    EMAIL_FROM, EMAIL_TO
"""
import argparse
import os
import time
from datetime import datetime

from dotenv import load_dotenv

from email_notifier import send_report
from log_analyzer import analyze_logs
from log_fetcher import fetch_error_logs


def run_once(args: argparse.Namespace) -> None:
    ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    print(f"[{ts}] Checking logs — last {args.lookback} min...")

    logs = fetch_error_logs(
        project_id=os.environ["GCP_PROJECT_ID"],
        lookback_minutes=args.lookback,
        credentials_path=os.environ["GOOGLE_APPLICATION_CREDENTIALS"],
    )
    print(f"         {len(logs)} ERROR/CRITICAL entries retrieved")

    if not logs:
        print("         No issues. Skipping analysis.")
        return

    print(f"         Analyzing with {args.model}...")
    analysis = analyze_logs(logs, model=args.model)

    if not analysis.get("has_issues", False):
        print(f"         Analysis: no actionable issues. No email sent.")
        return

    error_count = len(analysis.get("errors", []))
    print(f"         {error_count} issue(s) found. Sending email report...")
    send_report(analysis, lookback_minutes=args.lookback)
    print(f"         Done.")


def main() -> None:
    load_dotenv()

    parser = argparse.ArgumentParser(
        description="Monitor GCP data platform logs and send email alerts via Claude analysis."
    )
    parser.add_argument(
        "--interval",
        type=int,
        default=30,
        metavar="MINUTES",
        help="Polling interval in minutes (default: 30)",
    )
    parser.add_argument(
        "--lookback",
        type=int,
        default=60,
        metavar="MINUTES",
        help="Log window to inspect on each run in minutes (default: 60)",
    )
    parser.add_argument(
        "--model",
        default="claude-sonnet-4-6",
        help="Claude model for log analysis (default: claude-sonnet-4-6)",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Run a single check and exit (no loop)",
    )
    args = parser.parse_args()

    project = os.environ.get("GCP_PROJECT_ID", "agentic-dai")
    print("=" * 60)
    print(f"  GCP Log Monitor — project: {project}")
    print(f"  Interval : every {args.interval} min")
    print(f"  Log window: last {args.lookback} min per check")
    print(f"  Model    : {args.model}")
    print(f"  Mode     : {'single run' if args.once else 'continuous loop'}")
    print("=" * 60)

    if args.once:
        run_once(args)
        return

    print("Press Ctrl+C to stop.\n")
    while True:
        try:
            run_once(args)
        except KeyboardInterrupt:
            print("\nMonitor stopped.")
            break
        except Exception as exc:
            print(f"[ERROR] Monitoring cycle failed: {exc}")

        print(f"         Next check in {args.interval} min...")
        try:
            time.sleep(args.interval * 60)
        except KeyboardInterrupt:
            print("\nMonitor stopped.")
            break


if __name__ == "__main__":
    main()
