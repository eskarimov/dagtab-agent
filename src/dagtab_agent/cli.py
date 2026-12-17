from __future__ import annotations

import argparse
from importlib.metadata import PackageNotFoundError, version as pkg_version
from typing import Optional, Sequence

from dagtab_agent.client import diagnose

_FALLBACK_VERSION = "0.1.3"


def _get_version() -> str:
    try:
        return pkg_version("dagtab-agent")
    except PackageNotFoundError:
        return _FALLBACK_VERSION


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="dagtab-agent",
        description="DagTab Apache Airflow agent CLI.",
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {_get_version()}",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser(
        "diagnose",
        help="Verify DagTab configuration and backend connectivity.",
    )
    return parser


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        if exc.code is None:
            return 0
        if isinstance(exc.code, int):
            return exc.code
        return 1

    if args.command == "diagnose":
        diagnose()
        return 0

    parser.print_help()
    return 2


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
