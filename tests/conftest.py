"""Shared test configuration."""

import os

from hypothesis import settings

# CI runners are slower and noisier than a laptop: drop the per-example time limit there, so
# property tests cannot fail on timing alone, and print a blob to reproduce any failure.
settings.register_profile("ci", deadline=None, print_blob=True)
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "default"))
