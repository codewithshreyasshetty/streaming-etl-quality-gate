"""Streaming ETL quality gate: schema + DQ checks, DLQ, exactly-once sink."""

from .events import SimulatorConfig, generate_events
from .pipeline import PipelineConfig, StreamingPipeline
from .quality import QualityConfig, validate_quality, validate_schema

__all__ = [
    "PipelineConfig",
    "QualityConfig",
    "SimulatorConfig",
    "StreamingPipeline",
    "generate_events",
    "validate_quality",
    "validate_schema",
]
__version__ = "1.0.0"
