"""Microsoft Purview client.

Wraps the Purview Atlas REST API for DataSet registration + column-level
lineage.  When ``settings.purview_endpoint`` is unset the client falls back
to a filesystem-backed mock (``data/purview/``) so local demos can see the
catalog entries being produced without real Azure credentials.
"""
from __future__ import annotations

import json
import logging
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

log = logging.getLogger(__name__)


@dataclass
class DataSetAsset:
    qualified_name: str
    name: str
    schema: List[Dict[str, Any]]
    owner: str = "aireadydata"
    classification_labels: List[str] = field(default_factory=list)
    source_system: str = ""
    layer: str = "bronze"
    created_time: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())

    def to_atlas_entity(self) -> Dict[str, Any]:
        return {
            "typeName": "DataSet",
            "attributes": {
                "qualifiedName": self.qualified_name,
                "name": self.name,
                "owner": self.owner,
                "description": f"AIReadyData {self.layer} asset from {self.source_system}",
                "schema": self.schema,
                "sourceSystem": self.source_system,
                "layer": self.layer,
                "createdTime": self.created_time,
            },
            "classifications": [{"typeName": c} for c in self.classification_labels],
        }


@dataclass
class LineageEdge:
    source_qn: str
    target_qn: str
    transform: str
    source_columns: List[str] = field(default_factory=list)
    target_columns: List[str] = field(default_factory=list)
    column_mapping: List[Dict[str, str]] = field(default_factory=list)

    def to_atlas_process(self) -> Dict[str, Any]:
        return {
            "typeName": "Process",
            "attributes": {
                "qualifiedName": f"{self.source_qn}->{self.target_qn}",
                "name": self.transform,
                "inputs": [{"typeName": "DataSet", "uniqueAttributes": {"qualifiedName": self.source_qn}}],
                "outputs": [{"typeName": "DataSet", "uniqueAttributes": {"qualifiedName": self.target_qn}}],
                "columnMapping": json.dumps(self.column_mapping),
            },
        }


# ---------------------------------------------------------------------------
# Client
# ---------------------------------------------------------------------------
class PurviewClient:
    """REST client + local mock."""

    def __init__(
        self,
        endpoint: Optional[str] = None,
        tenant_id: Optional[str] = None,
        client_id: Optional[str] = None,
        client_secret: Optional[str] = None,
        mock_path: Optional[Path] = None,
    ):
        self.endpoint = endpoint
        self.tenant_id = tenant_id
        self.client_id = client_id
        self.client_secret = client_secret
        self.mock_path = Path(mock_path or "data/purview")
        self.mock_path.mkdir(parents=True, exist_ok=True)
        self._token: Optional[str] = None

    @property
    def is_mock(self) -> bool:
        return not (self.endpoint and self.client_id and self.client_secret)

    # --- Auth ----------------------------------------------------------------
    def _get_token(self) -> str:  # pragma: no cover - requires Azure
        if self._token:
            return self._token
        import requests  # type: ignore

        url = f"https://login.microsoftonline.com/{self.tenant_id}/oauth2/v2.0/token"
        resp = requests.post(url, data={
            "grant_type": "client_credentials",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "scope": "https://purview.azure.net/.default",
        })
        resp.raise_for_status()
        self._token = resp.json()["access_token"]
        return self._token

    def _headers(self) -> Dict[str, str]:  # pragma: no cover
        return {"Authorization": f"Bearer {self._get_token()}", "Content-Type": "application/json"}

    # --- Public API ----------------------------------------------------------
    def register_asset(self, asset: DataSetAsset) -> Dict[str, Any]:
        entity = asset.to_atlas_entity()
        if self.is_mock:
            path = self.mock_path / "assets" / f"{asset.qualified_name.replace('/', '_')}.json"
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(entity, indent=2, default=str))
            log.info("[mock] Purview registered asset: %s", asset.qualified_name)
            return {"status": "mock", "path": str(path)}
        # pragma: no cover
        import requests  # type: ignore

        url = f"{self.endpoint}/catalog/api/atlas/v2/entity"
        resp = requests.post(url, json={"entity": entity}, headers=self._headers())
        resp.raise_for_status()
        return resp.json()

    def emit_lineage(self, edge: LineageEdge) -> Dict[str, Any]:
        process = edge.to_atlas_process()
        if self.is_mock:
            path = self.mock_path / "lineage" / f"{edge.source_qn}__{edge.target_qn}.json".replace("/", "_")
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(json.dumps(process, indent=2, default=str))
            log.info("[mock] Purview lineage: %s -> %s", edge.source_qn, edge.target_qn)
            return {"status": "mock", "path": str(path)}
        # pragma: no cover
        import requests  # type: ignore

        url = f"{self.endpoint}/catalog/api/atlas/v2/entity"
        resp = requests.post(url, json={"entity": process}, headers=self._headers())
        resp.raise_for_status()
        return resp.json()

    def apply_sensitivity_label(self, qualified_name: str, label: str) -> Dict[str, Any]:
        if self.is_mock:
            path = self.mock_path / "labels.jsonl"
            with path.open("a") as f:
                f.write(json.dumps({
                    "qualified_name": qualified_name,
                    "label": label,
                    "applied_at": datetime.now(timezone.utc).isoformat(),
                }) + "\n")
            log.info("[mock] Sensitivity label %s applied to %s", label, qualified_name)
            return {"status": "mock"}
        return {"status": "not_implemented"}  # pragma: no cover

    # --- Convenience: emit from manifest + medallion plan --------------------
    def publish_run(self, manifest: Dict[str, Any], plan: Dict[str, Any]) -> Dict[str, int]:
        """Register all assets + lineage edges for a completed pipeline run."""
        count = {"assets": 0, "lineage": 0, "labels": 0}
        source = manifest["source_name"]
        table_profiles = {t["name"]: t for t in manifest["tables"]}
        for layer in ("bronze", "silver", "gold", "platinum"):
            for item in plan.get(layer, []):
                raw_name = item["name"]
                table_key = raw_name.split("_")[-1] if raw_name.count("_") >= 2 else raw_name
                tp = table_profiles.get(table_key) or {}
                schema = [
                    {"name": c["name"], "type": c.get("data_type", "STRING"),
                     "pii": (c.get("pii") or {}).get("category")}
                    for c in tp.get("columns", [])
                ]
                classifications = list({
                    (c.get("pii") or {}).get("category")
                    for c in tp.get("columns", []) if c.get("pii")
                }) if tp else []
                asset = DataSetAsset(
                    qualified_name=f"aireadydata://{source}/{layer}/{raw_name}",
                    name=raw_name,
                    schema=schema,
                    classification_labels=[c for c in classifications if c],
                    source_system=source,
                    layer=layer,
                )
                self.register_asset(asset)
                count["assets"] += 1
                # Label PII columns
                for cl in asset.classification_labels:
                    self.apply_sensitivity_label(asset.qualified_name, f"MIP.PII.{cl}")
                    count["labels"] += 1

        # Lineage: bronze → silver → gold → platinum
        for b, s, g, p in zip(plan.get("bronze", []), plan.get("silver", []),
                              plan.get("gold", []), plan.get("platinum", [])):
            for src, tgt, name in [
                (b["name"], s["name"], "bronze_to_silver"),
                (s["name"], g["name"], "silver_to_gold"),
                (g["name"], p["name"], "gold_to_platinum"),
            ]:
                edge = LineageEdge(
                    source_qn=f"aireadydata://{source}/{src}",
                    target_qn=f"aireadydata://{source}/{tgt}",
                    transform=name,
                )
                self.emit_lineage(edge)
                count["lineage"] += 1
        return count
