"""Backward-compatible module alias to `med_agent_core.temporal`."""
import importlib
import sys

sys.modules[__name__] = importlib.import_module("med_agent_core.temporal")
