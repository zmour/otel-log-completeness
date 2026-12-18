# SPDX-License-Identifier: Apache-2.0
"""Prove that OpenTelemetry logs arrived: sequence numbers, checkpoints, verifier."""

from .processor import SequenceLogRecordProcessor

__all__ = ["SequenceLogRecordProcessor"]
__version__ = "0.1.0"
