"""Backward-compatible module alias to `med_agent_core.chart_serializer`."""
import importlib
import sys

sys.modules[__name__] = importlib.import_module("med_agent_core.chart_serializer")
