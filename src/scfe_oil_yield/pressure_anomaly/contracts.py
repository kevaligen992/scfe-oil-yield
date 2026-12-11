"""Contracts for separator surge quarantine and vessel revision arbitration."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class AnomalyPolicy:
    """Thresholds governing outlier vessel attenuation, quarantine, and staleness.

    Two independent arbitration tracks are fused by the system:

    * Fleet-relative robust track (MAD median deviation across kettles): good at
      handling raw-material swings when three or more vessels are available, but
      statistically degenerate for one- or two-kettle fleets.
    * Absolute physical-envelope track (engineering pressure/temperature limits):
      fleet-size independent, so a single extreme overpressure is always caught
      even when no healthy peer exists for comparison. The soft limits only start
      attenuation; hard limits force quarantine regardless of peer statistics.
    """

    attenuate_threshold: float = 2.5
    quarantine_threshold: float = 5.0
    min_attenuated_weight: float = 0.15
    pressure_weight: float = 0.65
    temp_weight: float = 0.35
    min_calibration_epoch: int = 1
    # Absolute physical operating envelope (engineering units).
    pressure_soft_limit_mpa: float = 32.0
    pressure_hard_limit_mpa: float = 40.0
    temp_soft_limit_k: float = 335.0
    temp_hard_limit_k: float = 345.0


@dataclass(frozen=True)
class VesselAnomalyVerdict:
    """Per-kettle surge verdict and bounded trust weight."""

    vessel_id: str
    status: str
    robust_deviation: float
    raw_surge_score: float
    normalized_trust_weight: float
    attenuation_factor: float
    max_revision: int
    reason: str
    envelope_severity: float = 0.0
    arbitration_track: str = "fleet_relative"

    def to_dict(self) -> dict[str, Any]:
        return {
            "vessel_id": self.vessel_id,
            "status": self.status,
            "robust_deviation": self.robust_deviation,
            "raw_surge_score": self.raw_surge_score,
            "normalized_trust_weight": self.normalized_trust_weight,
            "attenuation_factor": self.attenuation_factor,
            "max_revision": self.max_revision,
            "reason": self.reason,
            "envelope_severity": self.envelope_severity,
            "arbitration_track": self.arbitration_track,
        }


@dataclass(frozen=True)
class AnomalyArbitrationReport:
    """Fleet arbitration result mapping each kettle to an attenuation factor."""

    active_generation: int
    min_calibration_epoch: int
    verdicts: tuple[VesselAnomalyVerdict, ...]
    attenuation_by_vessel: dict[str, float]
    quarantined_vessels: tuple[str, ...]
    rejected_stale_vessels: tuple[str, ...]
    trust_weight_sum: float
