"""Ordered fallback chain across targets with health-aware skipping."""

from stayline.fallback.chain import DEFAULT_FALL_THROUGH, FallbackChain, Target

__all__ = ["DEFAULT_FALL_THROUGH", "FallbackChain", "Target"]
