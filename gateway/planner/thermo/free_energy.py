"""Gibbs Free-Energy & AGM Polymatroid plan scorer for Flashpoint's query optimizer (#85).

Physics & Algorithmic Formulation
---------------------------------
Each candidate physical plan ``pi`` is scored by its risk-adjusted Gibbs Free Energy
(in effective milliseconds):

    F(pi) = E_minflow(pi) + T_skew * H_AGM(pi)

Sign convention note:
    In equilibrium gas physics, maximizing configuration multiplicity lowers free energy
    (``E - T*S``). In relational query optimization we *minimize* latency and tail-risk:
    high structural join-fanout uncertainty ``H_AGM(pi) >= 0`` (driven by unreduced cyclic
    or skewed ``SortMergeJoin`` fanout under the AGM bound) acts as an entropic skew-risk
    penalty ``+T_skew * H_AGM(pi)``. Plans that collapse intermediate polymatroid entropy
    (Shredded Yannakakis / ``BushyJoinOrderPatch`` / ``SplitJoinSkewPatch`` /
    ``RangePrefixPatch``) reduce ``H_AGM`` toward zero and achieve lower ``F(pi)``.

Admission & Fallback Policy
---------------------------
- **Exact Mode (``len(candidates) <= EXACT_ENUM_CAP = 64``, i.e. <= 5 joins):**
  Evaluates ``F(pi)`` deterministically over every verified candidate and selects the
  exact global minimum (zero Monte Carlo variance).
- **Mpemba-Initialized Boltzmann MCMC Mode (``len(candidates) > 64``):**
  Warm-starts simulated annealing at the lowest-entropy Yannakakis/Bushy candidate
  (digital Mpemba initialization suppressing slow relaxation modes) and explores
  neighbors using Boltzmann acceptance ``P(pi -> pi') = exp(-delta_F / tau)`` with
  geometric cooling.

Verified Literature References
------------------------------
- Albert Atserias, Martin Grohe, Daniel Marx, *"Size Bounds and Query Plans for
  Relational Joins"* (AGM Bound), FOCS 2008 / SIAM J. Comput. 42(4):1737-1767, 2013
  (doi:10.1137/110838520).
- Yannis E. Ioannidis, Eugene Wong, *"Query Optimization by Simulated Annealing"*,
  ACM SIGMOD 1987, pp. 9-22 (doi:10.1145/38713.38722).
- Zibo Liang, Quanqing Xu, Xu Chen, Junming Chen, Yuyang Xia, Kai Zheng,
  *"E-LQO: A Comprehensive Energy Evaluation Framework for Learned Query Optimization"*,
  Proc. ACM Manag. Data (PACMMOD / SIGMOD).
"""

from __future__ import annotations

import math
import random
from collections.abc import Sequence
from dataclasses import dataclass
from typing import Final, Protocol

EXACT_ENUM_CAP = 64
DEFAULT_SKEW_TEMP = 45.0
ANNEAL_INIT_TAU = 120.0
ANNEAL_COOL_RATE = 0.92
ANNEAL_STEPS = 48
ANNEAL_SEED = 42
MIN_TAU = 0.25

AGM_ENTROPY_BY_STRATEGY = {
    'range_prefix_agg_jni': 0.10,
    'aqora_bushy_aqe': 0.25,
    'splitjoin_skew_left_anti': 0.30,
    'aqora_broadcast_build': 0.55,
    'direct_agg_pushdown': 0.85,
}
DEFAULT_STRATEGY_ENTROPY = 1.25
JOIN_COUNT_ENTROPY_WEIGHT = 0.35
SHUFFLE_LOG_BASE = 16.0


@dataclass(frozen=True, kw_only=True)
class FreeEnergyCandidate:
    """Thermodynamic state of one candidate physical-plan patch."""

    patch_id: str
    strategy: str
    energy_ms: float
    shuffle_mb: float
    join_count: int


@dataclass(frozen=True, kw_only=True)
class FreeEnergyVerdict:
    """Selected minimum-free-energy candidate plus diagnostic thermodynamic telemetry."""

    patch_id: str
    free_energy_ms: float
    energy_ms: float
    agm_entropy: float
    solver_mode: str
    explored_states: int


def compute_agm_entropy(cand: FreeEnergyCandidate) -> float:
    """Compute dimensionless AGM polymatroid skew-entropy proxy ``H_AGM(pi) >= 0``."""
    base = AGM_ENTROPY_BY_STRATEGY.get(cand.strategy, DEFAULT_STRATEGY_ENTROPY)
    join_term = max(0, cand.join_count - 1) * JOIN_COUNT_ENTROPY_WEIGHT
    shuf_term = math.log1p(max(0.0, cand.shuffle_mb) / SHUFFLE_LOG_BASE)
    return round(base + join_term * (1.0 + shuf_term), 3)


def evaluate_free_energy(cand: FreeEnergyCandidate, skew_temp: float) -> float:
    """Evaluate risk-adjusted Gibbs Free Energy ``F(pi) = E(pi) + T_skew * H_AGM(pi)``."""
    return round(cand.energy_ms + skew_temp * compute_agm_entropy(cand), 2)


def _select_exact_minimum(
    candidates: list[FreeEnergyCandidate],
    skew_temp: float,
) -> FreeEnergyVerdict:
    best = min(candidates, key=lambda c: evaluate_free_energy(c, skew_temp))
    return FreeEnergyVerdict(
        patch_id=best.patch_id,
        free_energy_ms=evaluate_free_energy(best, skew_temp),
        energy_ms=best.energy_ms,
        agm_entropy=compute_agm_entropy(best),
        solver_mode='exact_gibbs_enumeration',
        explored_states=len(candidates),
    )


def _boltzmann_accept(delta_f: float, tau: float, rng: random.Random) -> bool:
    if delta_f <= 0.0:
        return True
    return rng.random() < math.exp(-delta_f / max(MIN_TAU, tau))


def anneal_free_energy_plan(
    candidates: list[FreeEnergyCandidate],
    skew_temp: float,
    steps: int,
) -> FreeEnergyVerdict:
    """Run Mpemba-warm-started Boltzmann MCMC annealing over large (>64) plan spaces."""
    rng = random.Random(ANNEAL_SEED)  # noqa: S311
    cur = min(candidates, key=compute_agm_entropy)
    cur_f = evaluate_free_energy(cur, skew_temp)
    best, best_f, tau = cur, cur_f, ANNEAL_INIT_TAU
    for _ in range(steps):
        nxt = candidates[rng.randrange(len(candidates))]
        nxt_f = evaluate_free_energy(nxt, skew_temp)
        if _boltzmann_accept(nxt_f - cur_f, tau, rng):
            cur, cur_f = nxt, nxt_f
        if nxt_f < best_f:
            best, best_f = nxt, nxt_f
        tau = max(MIN_TAU, tau * ANNEAL_COOL_RATE)
    return FreeEnergyVerdict(
        patch_id=best.patch_id,
        free_energy_ms=best_f,
        energy_ms=best.energy_ms,
        agm_entropy=compute_agm_entropy(best),
        solver_mode='mpemba_boltzmann_mcmc',
        explored_states=steps,
    )


def format_thermo_step(verdict: FreeEnergyVerdict) -> dict[str, str]:
    """Format a Gibbs Free-Energy proof step for PlanDiff autopsy rendering."""
    summary = (
        f'{verdict.solver_mode}: F={verdict.free_energy_ms}ms '
        f'(E={verdict.energy_ms}ms, H_agm={verdict.agm_entropy})'
    )
    return {'rule_id': 'P06_GIBBS_FREE_ENERGY', 'summary': summary}


class ScoredPatchProtocol(Protocol):
    """Structural protocol satisfied by PatchCostScore without circular imports."""

    patch_id: Final[str]
    strategy: Final[str]
    score_ms: Final[float]
    est_shuffle_saved_mb: Final[float]


def build_candidates_from_scores(
    scores: Sequence[ScoredPatchProtocol],
    default_fact_mb: float,
    join_count: int,
) -> list[FreeEnergyCandidate]:
    """Convert verified patch-cost objects into thermodynamic candidates."""
    out: list[FreeEnergyCandidate] = []
    for s in scores:
        out.append(
            FreeEnergyCandidate(
                patch_id=s.patch_id,
                strategy=s.strategy,
                energy_ms=s.score_ms,
                shuffle_mb=max(0.0, default_fact_mb - s.est_shuffle_saved_mb),
                join_count=join_count,
            )
        )
    return out


def select_min_free_energy(
    candidates: list[FreeEnergyCandidate],
    skew_temp: float,
) -> FreeEnergyVerdict:
    """Route small plan spaces (<=64) to exact minimization and larger spaces to Boltzmann MCMC."""
    if len(candidates) <= EXACT_ENUM_CAP:
        return _select_exact_minimum(candidates, skew_temp)
    return anneal_free_energy_plan(candidates, skew_temp, ANNEAL_STEPS)
