"""ClickHouse client factory."""

from __future__ import annotations

import argparse
from typing import Any

from clickhouse_driver import Client

from quant_system import quant_env


def build_clickhouse_client(
    *,
    host: str | None = None,
    port: int | None = None,
    user: str | None = None,
    password: str | None = None,
    receive_timeout_sec: int | None = None,
) -> Client:
    kw: dict[str, Any] = {
        "host": host if host is not None else quant_env.CLICKHOUSE_HOST,
        "port": port if port is not None else quant_env.CLICKHOUSE_PORT,
        "user": user if user is not None else quant_env.CLICKHOUSE_USER,
        "password": password if password is not None else quant_env.CLICKHOUSE_PASSWORD,
    }
    if receive_timeout_sec is not None and receive_timeout_sec > 0:
        kw["send_receive_timeout"] = int(receive_timeout_sec)
    return Client(**kw)


def clickhouse_client(
    args: argparse.Namespace,
    *,
    receive_timeout_attr: str | None = "receive_timeout_sec",
) -> Client:
    timeout = getattr(args, receive_timeout_attr, None) if receive_timeout_attr else None
    return build_clickhouse_client(
        host=args.host,
        port=args.port,
        user=args.user,
        password=args.password,
        receive_timeout_sec=timeout,
    )
