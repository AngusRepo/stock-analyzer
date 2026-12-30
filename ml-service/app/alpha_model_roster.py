"""Immutable model identities; TimeXer replaces, never aliases, DLinear. R33_MODELS is what
the monthly lifecycle trains: every family except the retired XGBoost (Q5) - the cross-sectional
LightGBM, ExtraTrees, TabM, GNN, the sequence TimeXer, PatchTST, iTransformer, the Alpha360
window family ALSTM (Wei 2026-12-06), and the formal decouple families ModernNCA and MASTER
(Wei 2026-12-15 / Card #713; R33_FAMILY_ADDITIONS, slotted after the TimeXer slots) - plus the
challengers R33_CHALLENGER_MODELS, an explicit allow-list (fold OOF only, never in model_set). The
monthly roster selection (services.r33_roster_selection) admits any of these R33_CANDIDATE_MODELS
that passes its absolute per-model gate (Wei 2026-11-29: every candidate that passes is selected).
A published R33 roster is any non-empty R33_SLOT_ORDER-ordered subset (validate_r33_roster; no
minimum size, Q3), read from the sealed object, not these constants. Challenger names are
market_conditioner.oof_alias(model, arm) (e.g. ExtraTrees_MKT9) or data-variant aliases
(e.g. LightGBM_NOETF, LightGBM_NOTECH, LightGBM_CHIPFUND, LightGBM_H20, MASTER_RESID3);
SUPPORTED_MODELS never holds them (challenger_identity rejects an alias that collides with a roster
name), SERVABLE_MODELS does. model_order(complete=True) stays exact: an eight-model set or a cohort
training model_set (R33_COHORT_MODEL_SETS: this checkout's R33_MODELS, the R33_FAMILY_DISABLED
subsets over {ModernNCA, MASTER}, the 2026-12 seven-family cohort's, or the 2026-11 core4 cohort's;
each stays live until a later cohort is cut over)."""
from __future__ import annotations

LEGACY_MODELS = ("LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN",
                 "DLinear", "PatchTST", "iTransformer")
TIMEXER_MODELS = tuple("TimeXer" if name == "DLinear" else name for name in LEGACY_MODELS)
R33_EXCLUDED_MODELS = ("XGBoost",)
# Families with no slot in the eight-model orders, appended after the TimeXer slots (R33 rosters only).
R33_FAMILY_ADDITIONS = ("ALSTM", "ModernNCA", "MASTER")
# The 2026-12 cohort trained the seven families before ALSTM; it stays complete until a later cohort.
R33_SEVEN_FAMILY_MODELS = tuple(name for name in TIMEXER_MODELS if name not in R33_EXCLUDED_MODELS)
# The 8-family R33 baseline (7 + ALSTM) and the 4 {ModernNCA, MASTER} disable combinations (SPEC §3.7).
R33_EIGHT_FAMILY_MODELS = (*R33_SEVEN_FAMILY_MODELS, "ALSTM")
R33_MODELS = (*R33_SEVEN_FAMILY_MODELS, *R33_FAMILY_ADDITIONS)
# Cohort training model_sets a complete roster may name: the 4 {ModernNCA, MASTER} combinations
# (supporting R33_FAMILY_DISABLED without deploy), the 2026-12 seven-family cohort, and the 2026-11
# core4 cohort (published 2026-11-24).
R33_CORE4_MODELS = ("LightGBM", "ExtraTrees", "TabM", "GNN")
R33_COHORT_MODEL_SETS = (
    R33_MODELS,
    (*R33_EIGHT_FAMILY_MODELS, "ModernNCA"),
    (*R33_EIGHT_FAMILY_MODELS, "MASTER"),
    R33_EIGHT_FAMILY_MODELS,
    R33_SEVEN_FAMILY_MODELS,
    R33_CORE4_MODELS,
)
SUPPORTED_MODELS = frozenset((*LEGACY_MODELS, "TimeXer", *R33_FAMILY_ADDITIONS))
# The neuralforecast families: trained and served from sequence records (close only), so they
# read no daily feature prep and their full-fit scope sits at the metadata top level.
NEURALFORECAST_MODELS = ("PatchTST", "iTransformer")
# Market-conditioner challengers: an explicit allow-list (Wei 2026-12-06, never FAMILIES x ARMS), alias -> (base
# family, arm) in slot order (base family in TIMEXER slot order, then arm). Name = market_conditioner.oof_alias(model, arm).
R33_CHALLENGER_BASE = {"LightGBM_MKT0": ("LightGBM", "mkt0"), "ExtraTrees_MKT0": ("ExtraTrees", "mkt0"),
                       "ExtraTrees_MKT9": ("ExtraTrees", "mkt9"), "ExtraTrees_MKT16": ("ExtraTrees", "mkt16"),
                       "TabM_MKT9": ("TabM", "mkt9"), "ExtraTrees_MKT18": ("ExtraTrees", "mkt18"),
                       "ExtraTrees_MKT16O": ("ExtraTrees", "mkt16o"), "ExtraTrees_MKT18O": ("ExtraTrees", "mkt18o")}
R33_MARKET_CHALLENGER_MODELS = tuple(R33_CHALLENGER_BASE)
# Data-variant challengers (ml-service app/variant_challengers.py): the base family's own payload with a
# transform or transform chain (pool + market block + RG + target horizon/resid3), alias -> (base family, variant).
# Mode (b) (D0 board#717, output/r33-decouple-20261215/D0_DECISION.md, 2026-12-19): keep existing 7 slots + add pool/horizon/resid3 configs.
R33_VARIANT_CHALLENGER_BASE = {
    "LightGBM_NOETF": ("LightGBM", "noetf"),
    "LightGBM_NOTECH": ("LightGBM", "notech"),
    "LightGBM_CHIPFUND": ("LightGBM", "chipfund"),
    "LightGBM_H20": ("LightGBM", "h20"),
    "MASTER_RESID3": ("MASTER", "resid3"),
    "LightGBM_NOTECH_MKT16O": ("LightGBM", "notech_mkt16o"),
    "LightGBM_CHIPFUND_MKT16O": ("LightGBM", "chipfund_mkt16o"),
    "LightGBM_H20_MKT16O": ("LightGBM", "h20_mkt16o"),
    "ModernNCA_MKT16O": ("ModernNCA", "mkt16o"),
    "MASTER_MKT16O": ("MASTER", "mkt16o"),
    "MASTER_RESID3_MKT16O": ("MASTER", "resid3_mkt16o"),
    "LightGBM_NOETF_CRASH": ("LightGBM", "noetf_crash"),
}
R33_CHALLENGER_BASE.update(R33_VARIANT_CHALLENGER_BASE)
R33_CHALLENGER_MODELS = tuple(R33_CHALLENGER_BASE)
# Modal lifecycle slot key (market_conditioner.LIFECYCLE_SLOTS / variant_challengers.LIFECYCLE_SLOTS, cohort
# challenger_metrics) -> name. The walk-forward trains exactly these slots.
R33_CHALLENGER_SLOTS = {
    "lgbm_mkt0": "LightGBM_MKT0", "et_mkt0": "ExtraTrees_MKT0", "et_mkt9": "ExtraTrees_MKT9",
    "et_mkt16": "ExtraTrees_MKT16", "tabm_mkt9": "TabM_MKT9", "et_mkt18": "ExtraTrees_MKT18",
    "et_mkt16o": "ExtraTrees_MKT16O", "et_mkt18o": "ExtraTrees_MKT18O",
    "lgbm_noetf": "LightGBM_NOETF",
    "lgbm_notech": "LightGBM_NOTECH", "lgbm_chipfund": "LightGBM_CHIPFUND",
    "lgbm_h20": "LightGBM_H20", "master_resid3": "MASTER_RESID3",
    "lgbm_notech_mkt16o": "LightGBM_NOTECH_MKT16O",
    "lgbm_chipfund_mkt16o": "LightGBM_CHIPFUND_MKT16O",
    "lgbm_h20_mkt16o": "LightGBM_H20_MKT16O",
    "modernnca_mkt16o": "ModernNCA_MKT16O",
    "master_mkt16o": "MASTER_MKT16O",
    "master_resid3_mkt16o": "MASTER_RESID3_MKT16O",
    "lgbm_noetf_crash": "LightGBM_NOETF_CRASH",
}
# Retired slots (Wei 2026-12-06: no longer trained, candidates, released or served). A cohort trained before
# (2026-12) still holds their fold OOF in challenger_metrics and names them in its sealed selection receipt;
# readers of such an object skip them. Never a slot, candidate or servable name again.
R33_RETIRED_CHALLENGER_SLOTS = {"lgbm_mkt9": "LightGBM_MKT9", "lgbm_mkt16": "LightGBM_MKT16",
                                "tabm_mkt0": "TabM_MKT0", "tabm_mkt16": "TabM_MKT16",
                                "lgbm_mkt18": "LightGBM_MKT18", "tabm_mkt18": "TabM_MKT18"}
R33_SLOT_ORDER = (*TIMEXER_MODELS, *R33_FAMILY_ADDITIONS, *R33_CHALLENGER_MODELS)
R33_CANDIDATE_MODELS = (*R33_MODELS, *R33_CHALLENGER_MODELS)
SERVABLE_MODELS = SUPPORTED_MODELS | frozenset(R33_CHALLENGER_MODELS)


def validate_r33_roster(names) -> tuple[str, ...]:
    """A published R33 roster: non-empty, no repeats, R33_SLOT_ORDER (families in TimeXer slot
    order, then ALSTM, then challengers), no DLinear, no XGBoost.

    No minimum size (Wei 2026-11-12 Q3): the monthly roster selection decides membership. XGBoost
    is retired from R33 (Q5), so a set holding it is a broken eight-model set, never an R33 roster.
    Serving and cutover read the roster from the sealed object (bundle/ensemble model_order); the
    R33_MODELS constant only says what the monthly lifecycle trains."""
    order = tuple(names) if isinstance(names, (list, tuple)) else ()
    if (not order or "XGBoost" in order
            or order != tuple(name for name in R33_SLOT_ORDER if name in order)):
        raise ValueError("alpha_roster_r33_order_invalid")
    return order


def r33_slot_order(names) -> tuple[str, ...]:
    """R33_SLOT_ORDER restricted to names; a name outside it raises."""
    names = set(names)
    if not names <= set(R33_SLOT_ORDER):
        raise ValueError("alpha_roster_r33_unknown_model:" + ",".join(sorted(map(str, names - set(R33_SLOT_ORDER)))))
    return tuple(name for name in R33_SLOT_ORDER if name in names)


def is_r33_roster(names) -> bool:
    try:
        validate_r33_roster(names)
        return True
    except ValueError:
        return False


def validate_r33_training_model_set(names) -> tuple[str, ...]:
    """A valid R33 cohort training model_set: non-empty, no repeats, strictly in R33_MODELS
    slot order, and every member in R33_MODELS (base families only; never challengers,
    XGBoost, or DLinear). Supports R33_FAMILY_DISABLED over any proper subset of R33_MODELS
    while preserving at least one active family (Card #865 / TY-11)."""
    order = tuple(names) if isinstance(names, (list, tuple)) else ()
    if not order or order != tuple(name for name in R33_MODELS if name in order):
        raise ValueError("alpha_roster_r33_training_model_set_invalid")
    return order


def is_r33_training_model_set(names) -> bool:
    try:
        validate_r33_training_model_set(names)
        return True
    except ValueError:
        return False


def model_order(names, *, complete=False) -> tuple[str, ...]:
    """Slot order of a model set; `complete` requires an exact eight-model set or a cohort training
    model_set (R33_COHORT_MODEL_SETS). A set holding a challenger iterates in R33_SLOT_ORDER and is
    never complete.
    An R33 object's own roster (which may differ from R33_MODELS) is checked by
    validate_r33_roster at the R33 call sites, never here."""
    names = set(names)
    if "DLinear" in names and "TimeXer" in names:
        raise ValueError("alpha_roster_mixed_replacement_slot")
    if names & set(R33_FAMILY_ADDITIONS) and not names & set(R33_CHALLENGER_MODELS):
        # ALSTM has no slot in the eight-model orders either: a set holding it is complete only as a
        # cohort training model_set and otherwise iterates in the R33 slot order.
        if "DLinear" in names:
            raise ValueError("alpha_roster_r33_family_requires_r33_roster")
        if complete:
            for model_set in R33_COHORT_MODEL_SETS:
                if names == set(model_set):
                    return model_set
            raise ValueError("alpha_roster_requires_exactly_eight_models")
        return R33_SLOT_ORDER
    if names & set(R33_CHALLENGER_MODELS):
        # A challenger has no slot in the eight-model orders: only an R33 roster holds one, so the
        # set can never be complete, and its iteration order is the R33 slot order.
        if complete or "DLinear" in names:
            raise ValueError("alpha_roster_challenger_requires_r33_roster")
        return R33_SLOT_ORDER
    if complete:
        for model_set in R33_COHORT_MODEL_SETS:
            if names == set(model_set):
                return model_set
    order = TIMEXER_MODELS if "TimeXer" in names else LEGACY_MODELS
    if complete and names != set(order):
        raise ValueError("alpha_roster_requires_exactly_eight_models")
    return order


def validate_order(names) -> tuple[str, ...]:
    order = tuple(names)
    if order not in (LEGACY_MODELS, TIMEXER_MODELS) and not is_r33_roster(order):
        raise ValueError("alpha_roster_order_invalid")
    return order


def stacker_features(order) -> tuple[str, ...]:
    order = validate_order(order)
    return tuple([f"{name}.rank" for name in order]
                 + [f"{name}.available" for name in order])


def is_complete_roster(names) -> bool:
    try:
        model_order(names, complete=True)
        return True
    except (ValueError, TypeError):
        return False


def serving_roster_order(names, *, published=None) -> tuple[str, ...]:
    """Slot order of a served model set, never compared with R33_MODELS (that constant only says
    what the monthly lifecycle trains; serving holds whatever roster the sealed object published).

    An exact eight-model set stands on its own. Any other set must be an R33 roster
    (validate_r33_roster) AND equal `published`, the pool's or ensemble's own model_order: a pool
    that lost one model is otherwise indistinguishable from a smaller published roster.
    `published`, when given, must equal the returned order for an eight-model set too."""
    names = set(names)
    if "DLinear" in names and "TimeXer" in names:
        raise ValueError("alpha_roster_mixed_replacement_slot")
    order = next((o for o in (LEGACY_MODELS, TIMEXER_MODELS) if names == set(o)), None)
    if order is None:
        order = tuple(name for name in R33_SLOT_ORDER if name in names)
        if not names <= set(R33_SLOT_ORDER) or not is_r33_roster(order):
            raise ValueError("alpha_roster_requires_exactly_eight_models")
        if published is None:
            raise ValueError("alpha_roster_r33_published_order_required")
    if published is not None and (not isinstance(published, (list, tuple)) or tuple(published) != order):
        raise ValueError("alpha_roster_serving_order_not_published")
    return order


def published_model_order(query):
    """The ensemble pointer owns the slot replacement, never newest artifacts."""
    import json
    rows = query("SELECT a.payload_json, a.payload_checksum, a.state, a.production_effect, "
        "p.payload_checksum AS pointer_payload_checksum FROM active8_ensemble_pointer_v1 p "
        "JOIN active8_ensemble_artifacts_v1 a ON a.artifact_id=p.artifact_id WHERE p.singleton_id=1", [])
    if not rows:
        return LEGACY_MODELS
    if len(rows) != 1:
        raise ValueError('alpha_roster_published_pointer_ambiguous')
    row = rows[0]
    payload = json.loads(row['payload_json'])
    if (row.get('state') != 'production' or int(row.get('production_effect') or 0) != 1
            or row.get('payload_checksum') != row.get('pointer_payload_checksum')
            or payload.get('payload_checksum') != row.get('payload_checksum')):
        raise ValueError('alpha_roster_published_pointer_invalid')
    return validate_order(payload['model_order'])


# ── Card #954 (P1 learning Batch 954-ng-2): PG-native SQL (additive; D1 unchanged) ──

ALPHA_MODEL_ROSTER_PUBLISHED_ORDER_PG_SQL = """
SELECT a.payload_json,
       a.payload_checksum,
       a.state,
       a.production_effect,
       p.payload_checksum AS pointer_payload_checksum
  FROM learning.active8_ensemble_pointer_v1 p
  JOIN learning.active8_ensemble_artifacts_v1 a
    ON a.artifact_id = p.artifact_id
 WHERE p.singleton_id = 1
""".strip()
