"""Medallion architecture generator: produces Bronze/Silver/Gold/Platinum DDL
and Fabric notebooks from a discovery manifest."""
from .architect import generate_medallion, MedallionPlan
from .types import map_source_type_to_spark
from .notebook_writer import write_notebook

__all__ = ["generate_medallion", "MedallionPlan", "map_source_type_to_spark", "write_notebook"]
