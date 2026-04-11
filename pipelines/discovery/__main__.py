"""Allow `python -m pipelines.discovery`."""
from .discovery import main

if __name__ == "__main__":
    raise SystemExit(main())
