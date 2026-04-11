"""Discovery engine: introspect source databases and build schema manifests."""
from .connectors import get_connector, BaseConnector
from .discovery import discover_source, AIReadinessScorer
from .pii import detect_pii

__all__ = ["get_connector", "BaseConnector", "discover_source", "AIReadinessScorer", "detect_pii"]
