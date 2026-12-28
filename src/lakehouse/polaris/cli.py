"""Command line entry point of the ``polaris-init`` Job."""

import logging

from lakehouse.polaris.client import RequestsPolarisTransport
from lakehouse.polaris.initializer import CatalogInitializer
from lakehouse.polaris.models import InitSettings


def main() -> int:
    """Initialise Polaris from environment variables.

    Returns:
        Process exit code.
    """
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    CatalogInitializer(InitSettings.from_env(), RequestsPolarisTransport()).run()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
