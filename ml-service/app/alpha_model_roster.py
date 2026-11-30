"""Immutable model identities; TimeXer replaces, never aliases, DLinear. R33_MODELS is what
the monthly lifecycle trains: every family except the retired XGBoost (Q5) - the cross-sectional
LightGBM, ExtraTrees, TabM, GNN and the sequence TimeXer, PatchTST, iTransformer - plus the nine
market-conditioner challengers R33_CHALLENGER_MODELS (fold OOF only, never in model_set). The
monthly roster selection (services.r33_roster_selection) admits any of these R33_CANDIDATE_MODELS
that passes its absolute per-model gate (Wei 2026-11-29: every candidate that passes is selected).
A published R33 roster is any non-empty R33_SLOT_ORDER-ordered subset (validate_r33_roster; no
minimum size, Q3), read from the sealed object, not these constants. Challenger names are
market_conditioner.oof_alias(model, arm) (e.g. LightGBM_MKT9); SUPPORTED_MODELS never holds
them (challenger_identity rejects an alias that collides with a roster name), SERVABLE_MODELS
does. model_order(complete=True) stays exact: an eight-model set or a cohort training model_set
(R33_COHORT_MODEL_SETS: this checkout's R33_MODELS, or the 2026-11 core4 cohort's, which stays live
until a new cohort is cut over)."""
from __future__ import annotations

LEGACY_MODELS = ("LightGBM", "XGBoost", "ExtraTrees", "TabM", "GNN",
                 "DLinear", "PatchTST", "iTransformer")
TIMEXER_MODELS = tuple("TimeXer" if name == "DLinear" else name for name in LEGACY_MODELS)
R33_EXCLUDED_MODELS = ("XGBoost",)
R33_MODELS = tuple(name for name in TIMEXER_MODELS if name not in R33_EXCLUDED_MODELS)
# Cohort training model_sets a complete roster may name: the 2026-11 cohort trained core4 (published
# 2026-11-24, R33_EXCLUDED_MODELS then also held the sequence families); its manifests, bundle and
# ensemble keep naming that set until a later cohort is cut over, so it stays complete here.
R33_CORE4_MODELS = ("LightGBM", "ExtraTrees", "TabM", "GNN")
R33_COHORT_MODEL_SETS = (R33_MODELS, R33_CORE4_MODELS)
SUPPORTED_MODELS = frozenset((*LEGACY_MODELS, "TimeXer"))
# The neuralforecast families: trained and served from sequence records (close only), so they
# read no daily feature prep and their full-fit scope sits at the metadata top level.
NEURALFORECAST_MODELS = ("PatchTST", "iTransformer")
# Market-conditioner challengers (market_conditioner.FAMILIES x ARMS), slot order: base family in
# TIMEXER slot order, then arm mkt0 / mkt9 / mkt16. Name = market_conditioner.oof_alias(model, arm).
R33_CHALLENGER_ARMS = ("mkt0", "mkt9", "mkt16")
R33_CHALLENGER_BASE = {f"{model}_{arm.upper()}": (model, arm)
                       for model in ("LightGBM", "ExtraTrees", "TabM") for arm in R33_CHALLENGER_ARMS}
R33_CHALLENGER_MODELS = tuple(R33_CHALLENGER_BASE)
# Modal lifecycle slot key (market_conditioner.LIFECYCLE_SLOTS, cohort challenger_metrics) -> name.
R33_CHALLENGER_SLOTS = {f"{short}_{arm}": f"{model}_{arm.upper()}"
                        for short, model in (("lgbm", "LightGBM"), ("et", "ExtraTrees"), ("tabm", "TabM"))
                        for arm in R33_CHALLENGER_ARMS}
R33_SLOT_ORDER = (*TIMEXER_MODELS, *R33_CHALLENGER_MODELS)
R33_CANDIDATE_MODELS = (*R33_MODELS, *R33_CHALLENGER_MODELS)
SERVABLE_MODELS = SUPPORTED_MODELS | frozenset(R33_CHALLENGER_MODELS)


def validate_r33_roster(names) -> tuple[str, ...]:
    """A published R33 roster: non-empty, no repeats, R33_SLOT_ORDER (families in TimeXer slot
    order, then challengers), no DLinear, no XGBoost.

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


def model_order(names, *, complete=False) -> tuple[str, ...]:
    """Slot order of a model set; `complete` requires an exact eight-model set or a cohort training
    model_set (R33_COHORT_MODEL_SETS). A set holding a challenger iterates in R33_SLOT_ORDER and is
    never complete.
    An R33 object's own roster (which may differ from R33_MODELS) is checked by
    validate_r33_roster at the R33 call sites, never here."""
    names = set(names)
    if "DLinear" in names and "TimeXer" in names:
        raise ValueError("alpha_roster_mixed_replacement_slot")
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
