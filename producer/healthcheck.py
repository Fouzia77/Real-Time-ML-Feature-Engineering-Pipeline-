#!/usr/bin/env python3
"""Kafka connectivity probe for Docker healthcheck."""
import os
import socket
import sys


def main() -> int:
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
    host, _, port = bootstrap.partition(":")
    port_n = int(port or "9092")
    try:
        with socket.create_connection((host, port_n), timeout=5):
            return 0
    except OSError:
        return 1


if __name__ == "__main__":
    sys.exit(main())
