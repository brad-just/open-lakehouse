"""Allow ``python -m lakehouse.checks``."""

import sys

from lakehouse.checks.cli import main

sys.exit(main())
