"""Create the soak namespace and table via Iceberg REST Catalog (PolarIS)."""

from __future__ import annotations

import asyncio

import uvloop

from catalog import init_catalog


def main() -> None:
    uvloop.install()
    asyncio.run(init_catalog())


if __name__ == "__main__":
    main()
