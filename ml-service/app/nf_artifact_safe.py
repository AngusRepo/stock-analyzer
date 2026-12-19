"""Safe dual-format loader and zero-pickle serializer for NeuralForecast `.zip` artifacts.

Implements Card #715 (SPEC r3 §3.3):
- Format 1 (`nf-safetensors-v1`): zero pickle, zero `torch.load`, zero temp files.
  Zip contains only `.json` and `.safetensors` members (`manifest.json`,
  `alias_to_model.json`, `configuration.json`, `models/<idx>/hparams.json`,
  `models/<idx>/weights.safetensors`).
- Format 2 (legacy 2026-12 Modal `.zip` without `manifest.json`):
  Flat archive restricted to `alias_to_model.pkl`, `configuration.pkl`, and `*.ckpt`.
  `.pkl` files are decoded via `_ZeroGlobalUnpickler` (zero allowed globals), and
  `*.ckpt` files are loaded via `torch.load(..., map_location="cpu", weights_only=True)`
  inside `torch.serialization.safe_globals(ALLOWED_LOSS_CLASSES)`.
"""
from __future__ import annotations

import copy
import io
import json
import pickle
import zipfile
from pathlib import PurePosixPath
from typing import Any

NF_SAFETENSORS_FORMAT_VERSION = "nf-safetensors-v1"
ALLOWED_NF_MODEL_CLASS_NAMES = frozenset({"patchtst", "itransformer"})
LOSS_CLASS_NAMES = ("MAE", "MSE", "RMSE", "MAPE", "SMAPE", "HuberLoss")
CONFIG_ATTRIBUTES = (
    "h",
    "freq",
    "_fitted",
    "local_scaler_type",
    "local_static_scaler_type",
    "scalers_",
    "static_scalers_",
    "categorical_vocab_",
    "id_col",
    "time_col",
    "target_col",
    "prediction_intervals",
    "_cs_df",
)


def _load_loss_registry() -> dict[str, type[Any]]:
    from neuralforecast.losses.pytorch import HuberLoss, MAE, MAPE, MSE, RMSE, SMAPE

    return {
        "MAE": MAE,
        "MSE": MSE,
        "RMSE": RMSE,
        "MAPE": MAPE,
        "SMAPE": SMAPE,
        "HuberLoss": HuberLoss,
    }


def _load_model_class_registry() -> dict[str, type[Any]]:
    from neuralforecast.models import PatchTST, iTransformer

    return {
        "patchtst": PatchTST,
        "itransformer": iTransformer,
    }


def _strict_json_loads(raw: bytes, *, member_name: str) -> Any:
    def _reject_constant(token: str) -> Any:
        raise ValueError(f"nf_artifact_invalid_json_constant:{member_name}:{token}")

    try:
        return json.loads(raw.decode("utf-8"), parse_constant=_reject_constant)
    except ValueError:
        raise
    except Exception as exc:
        raise ValueError(f"nf_artifact_invalid_json:{member_name}:{exc}") from exc


def _strict_json_dumps(obj: Any, *, context: str) -> bytes:
    try:
        return json.dumps(obj, sort_keys=True, allow_nan=False).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise ValueError(f"nf_artifact_non_json_serializable:{context}:{exc}") from exc


def _validate_zip_members(zf: zipfile.ZipFile) -> dict[str, zipfile.ZipInfo]:
    infos = zf.infolist()
    if not infos:
        raise ValueError("nf_artifact_empty_zip")
    members: dict[str, zipfile.ZipInfo] = {}
    for info in infos:
        name = info.filename
        if (
            info.is_dir()
            or not name
            or name.startswith("/")
            or name.startswith("\\")
            or "\\" in name
        ):
            raise ValueError(f"nf_artifact_invalid_zip_member:{name}")
        parts = PurePosixPath(name).parts
        if any(part in {"", ".", ".."} for part in parts):
            raise ValueError(f"nf_artifact_zip_path_traversal:{name}")
        if name in members:
            raise ValueError(f"nf_artifact_duplicate_zip_member:{name}")
        members[name] = info
    return members


def _serialize_loss(loss_obj: Any, loss_registry: dict[str, type[Any]]) -> dict[str, Any]:
    cls_name = type(loss_obj).__name__
    if cls_name not in loss_registry:
        raise ValueError(f"nf_artifact_unsupported_loss:{cls_name}")
    descriptor: dict[str, Any] = {"__nf_loss__": cls_name}
    horizon_weight = getattr(loss_obj, "horizon_weight", None)
    if horizon_weight is not None:
        if hasattr(horizon_weight, "detach"):
            horizon_weight = horizon_weight.detach().cpu().tolist()
        elif hasattr(horizon_weight, "tolist"):
            horizon_weight = horizon_weight.tolist()
        descriptor["horizon_weight"] = [float(x) for x in horizon_weight]
    if cls_name == "HuberLoss":
        delta = getattr(loss_obj, "delta", None)
        if delta is not None:
            descriptor["delta"] = float(delta)
    return descriptor


def _deserialize_loss(desc: Any, loss_registry: dict[str, type[Any]]) -> Any:
    if not isinstance(desc, dict) or "__nf_loss__" not in desc:
        raise ValueError(f"nf_artifact_invalid_loss_descriptor:{type(desc).__name__}")
    cls_name = str(desc["__nf_loss__"])
    loss_cls = loss_registry.get(cls_name)
    if loss_cls is None:
        raise ValueError(f"nf_artifact_unknown_loss:{cls_name}")
    kwargs: dict[str, Any] = {}
    if desc.get("horizon_weight") is not None:
        kwargs["horizon_weight"] = [float(x) for x in desc["horizon_weight"]]
    if cls_name == "HuberLoss" and desc.get("delta") is not None:
        kwargs["delta"] = float(desc["delta"])
    return loss_cls(**kwargs)


def _assert_json_primitive_tree(value: Any, *, path: str) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, list):
        return [_assert_json_primitive_tree(v, path=f"{path}[]") for v in value]
    if isinstance(value, dict):
        out: dict[str, Any] = {}
        for k, v in value.items():
            if not isinstance(k, str):
                raise ValueError(f"nf_artifact_non_string_dict_key:{path}:{type(k).__name__}")
            out[k] = _assert_json_primitive_tree(v, path=f"{path}.{k}")
        return out
    raise ValueError(f"nf_artifact_unsupported_hparam_type:{path}:{type(value).__name__}")


def _resolve_model_class_name(model: Any) -> str:
    cls_name = model.__class__.__name__.lower()
    if cls_name in ALLOWED_NF_MODEL_CLASS_NAMES:
        return cls_name
    base_name = model.__class__.__base__.__name__.lower()
    if base_name in ALLOWED_NF_MODEL_CLASS_NAMES:
        return base_name
    raise ValueError(f"nf_artifact_unsupported_model_class:{model.__class__.__name__}")


def serialize_nf_safetensors_zip(nf: Any) -> bytes:
    """Serialize a fitted NeuralForecast instance into zero-pickle `nf-safetensors-v1` zip bytes."""
    import neuralforecast
    from safetensors.torch import save as safetensors_save

    loss_registry = _load_loss_registry()
    models = list(getattr(nf, "models", None) or [])
    if not models:
        raise ValueError("nf_artifact_no_models")

    config_dict = {attr: getattr(nf, attr, None) for attr in CONFIG_ATTRIBUTES}
    config_bytes = _strict_json_dumps(
        _assert_json_primitive_tree(config_dict, path="configuration"),
        context="configuration",
    )

    alias_to_model: dict[str, str] = {}
    manifest_models: list[dict[str, Any]] = []
    model_blobs: list[tuple[str, bytes]] = []

    for idx, model in enumerate(models):
        model_class = _resolve_model_class_name(model)
        alias = str(getattr(model, "alias", None) or repr(model))
        alias_to_model[alias] = model_class

        raw_hparams = copy.deepcopy(dict(model.hparams))
        raw_hparams.pop("callbacks", None)
        clean_hparams: dict[str, Any] = {}
        for key, value in raw_hparams.items():
            if key in {"loss", "valid_loss"} and value is not None:
                clean_hparams[key] = _serialize_loss(value, loss_registry)
            else:
                clean_hparams[key] = _assert_json_primitive_tree(value, path=f"hparams.{key}")

        hparams_path = f"models/{idx}/hparams.json"
        weights_path = f"models/{idx}/weights.safetensors"
        hparams_bytes = _strict_json_dumps(clean_hparams, context=hparams_path)

        state_dict = {
            str(k): v.detach().cpu().contiguous().clone()
            for k, v in model.state_dict().items()
        }
        weights_bytes = safetensors_save(state_dict)

        model_blobs.append((hparams_path, hparams_bytes))
        model_blobs.append((weights_path, weights_bytes))
        manifest_models.append({
            "index": idx,
            "alias": alias,
            "model_class": model_class,
            "hparams_path": hparams_path,
            "weights_path": weights_path,
            "tensor_count": len(state_dict),
        })

    manifest = {
        "format_version": NF_SAFETENSORS_FORMAT_VERSION,
        "neuralforecast_version": str(getattr(neuralforecast, "__version__", "")),
        "models": manifest_models,
    }
    manifest_bytes = _strict_json_dumps(manifest, context="manifest")
    alias_bytes = _strict_json_dumps(alias_to_model, context="alias_to_model")

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr("manifest.json", manifest_bytes)
        zf.writestr("alias_to_model.json", alias_bytes)
        zf.writestr("configuration.json", config_bytes)
        for member_path, payload in model_blobs:
            zf.writestr(member_path, payload)
    return buf.getvalue()


def _reconstruct_neuralforecast(models: list[Any], config_dict: dict[str, Any]) -> Any:
    from neuralforecast import NeuralForecast

    nf = NeuralForecast(
        models=models,
        freq=config_dict["freq"],
        local_scaler_type=config_dict.get("local_scaler_type", None),
        local_static_scaler_type=config_dict.get("local_static_scaler_type", None),
    )
    for attr, default in (("id_col", "unique_id"), ("time_col", "ds"), ("target_col", "y")):
        setattr(nf, attr, config_dict.get(attr, default))
    for attr in ("prediction_intervals", "_cs_df"):
        setattr(nf, attr, config_dict.get(attr, None))
    nf._fitted = config_dict["_fitted"]
    nf.scalers_ = config_dict.get("scalers_", {})
    nf.static_scalers_ = config_dict.get("static_scalers_", {})
    nf.categorical_vocab_ = config_dict.get("categorical_vocab_", {})
    return nf


def _load_v1_safetensors_zip(zf: zipfile.ZipFile, members: dict[str, zipfile.ZipInfo]) -> Any:
    from neuralforecast.common._base_model import _disable_torch_init
    from safetensors.torch import load as safetensors_load

    # Zero pickle, zero .ckpt allowed anywhere in a nf-safetensors-v1 archive.
    for name in members:
        if not (name.endswith(".json") or name.endswith(".safetensors")):
            raise ValueError(f"nf_artifact_v1_disallowed_member:{name}")

    for required in ("manifest.json", "alias_to_model.json", "configuration.json"):
        if required not in members:
            raise ValueError(f"nf_artifact_v1_missing_member:{required}")

    manifest = _strict_json_loads(zf.read(members["manifest.json"]), member_name="manifest.json")
    if not isinstance(manifest, dict) or manifest.get("format_version") != NF_SAFETENSORS_FORMAT_VERSION:
        raise ValueError(
            f"nf_artifact_v1_invalid_format_version:{manifest.get('format_version') if isinstance(manifest, dict) else type(manifest).__name__}"
        )

    model_entries = manifest.get("models")
    if not isinstance(model_entries, list) or not model_entries:
        raise ValueError("nf_artifact_v1_empty_models")

    _strict_json_loads(zf.read(members["alias_to_model.json"]), member_name="alias_to_model.json")
    config_dict = _strict_json_loads(zf.read(members["configuration.json"]), member_name="configuration.json")
    if not isinstance(config_dict, dict):
        raise ValueError("nf_artifact_v1_invalid_configuration")

    model_registry = _load_model_class_registry()
    loss_registry = _load_loss_registry()

    loaded_models: list[Any] = []
    for entry in model_entries:
        if not isinstance(entry, dict):
            raise ValueError("nf_artifact_v1_invalid_model_entry")
        model_class_name = str(entry.get("model_class") or "").strip().lower()
        model_cls = model_registry.get(model_class_name)
        if model_cls is None:
            raise ValueError(f"nf_artifact_v1_unsupported_model_class:{model_class_name}")

        hparams_path = str(entry.get("hparams_path") or "")
        weights_path = str(entry.get("weights_path") or "")
        if hparams_path not in members or not hparams_path.endswith(".json"):
            raise ValueError(f"nf_artifact_v1_missing_hparams:{hparams_path}")
        if weights_path not in members or not weights_path.endswith(".safetensors"):
            raise ValueError(f"nf_artifact_v1_missing_weights:{weights_path}")

        hparams = _strict_json_loads(zf.read(members[hparams_path]), member_name=hparams_path)
        if not isinstance(hparams, dict):
            raise ValueError(f"nf_artifact_v1_invalid_hparams:{hparams_path}")
        for loss_key in ("loss", "valid_loss"):
            if loss_key in hparams and hparams[loss_key] is not None:
                hparams[loss_key] = _deserialize_loss(hparams[loss_key], loss_registry)

        state_dict = safetensors_load(zf.read(members[weights_path]))
        expected_tensors = entry.get("tensor_count")
        if expected_tensors is not None and len(state_dict) != int(expected_tensors):
            raise ValueError(
                f"nf_artifact_v1_tensor_count_mismatch:{len(state_dict)}!={expected_tensors}"
            )

        with _disable_torch_init():
            model = model_cls(**hparams)
        model.load_state_dict(state_dict, strict=True, assign=True)
        alias = str(entry.get("alias") or "").strip()
        if alias:
            model.alias = alias
        loaded_models.append(model)

    return _reconstruct_neuralforecast(loaded_models, config_dict)


class _ZeroGlobalUnpickler(pickle.Unpickler):
    """Unpickler allowing zero globals (primitive dicts/lists/strings/ints/floats/bools/None only)."""

    def find_class(self, module: str, name: str) -> Any:
        raise pickle.UnpicklingError(f"forbidden_global:{module}.{name}")

    def persistent_load(self, pid: Any) -> Any:
        raise pickle.UnpicklingError("forbidden_persistent_load")


def _zero_global_unpickle(raw: bytes) -> Any:
    return _ZeroGlobalUnpickler(io.BytesIO(raw)).load()


def _load_legacy_modal_nf_zip(zf: zipfile.ZipFile, members: dict[str, zipfile.ZipInfo]) -> Any:
    import torch
    from neuralforecast.common._base_model import _disable_torch_init

    ckpt_names: list[str] = []
    for name in members:
        if "/" in name:
            raise ValueError(f"nf_artifact_legacy_nested_member:{name}")
        if name in {"alias_to_model.pkl", "configuration.pkl"}:
            continue
        if name.endswith(".ckpt"):
            ckpt_names.append(name)
            continue
        raise ValueError(f"nf_artifact_legacy_disallowed_member:{name}")

    if "configuration.pkl" not in members or not ckpt_names:
        raise ValueError("nf_artifact_legacy_incomplete_archive")

    alias_to_model: dict[str, str] = {}
    if "alias_to_model.pkl" in members:
        raw_alias = _zero_global_unpickle(zf.read(members["alias_to_model.pkl"]))
        if not isinstance(raw_alias, dict):
            raise ValueError("nf_artifact_legacy_invalid_alias_map")
        alias_to_model = {str(k): str(v) for k, v in raw_alias.items()}

    config_dict = _zero_global_unpickle(zf.read(members["configuration.pkl"]))
    if not isinstance(config_dict, dict):
        raise ValueError("nf_artifact_legacy_invalid_configuration")

    model_registry = _load_model_class_registry()
    loss_registry = _load_loss_registry()
    allowed_losses = list(loss_registry.values())

    loaded_models: list[Any] = []
    for ckpt_name in sorted(ckpt_names):
        model_name = "_".join(ckpt_name.split("_")[:-1])
        model_class_name = str(alias_to_model.get(model_name, model_name)).strip().lower()
        model_cls = model_registry.get(model_class_name)
        if model_cls is None:
            raise ValueError(f"nf_artifact_legacy_unsupported_model_class:{model_class_name}")

        ckpt_bytes = zf.read(members[ckpt_name])
        with torch.serialization.safe_globals(allowed_losses):
            content = torch.load(io.BytesIO(ckpt_bytes), map_location="cpu", weights_only=True)
        if not isinstance(content, dict) or "hyper_parameters" not in content or "state_dict" not in content:
            raise ValueError(f"nf_artifact_legacy_invalid_ckpt:{ckpt_name}")

        with _disable_torch_init():
            model = model_cls(**content["hyper_parameters"])
        model.load_state_dict(content["state_dict"], strict=True, assign=True)
        model.alias = model_name
        loaded_models.append(model)

    return _reconstruct_neuralforecast(loaded_models, config_dict)


def load_nf_artifact_safe(raw: bytes) -> Any:
    """Load a NeuralForecast `.zip` artifact in memory (supports `nf-safetensors-v1` and legacy Modal `.zip`)."""
    try:
        zf = zipfile.ZipFile(io.BytesIO(raw), "r")
    except zipfile.BadZipFile as exc:
        raise ValueError(f"nf_artifact_invalid_zip:{exc}") from exc

    with zf:
        members = _validate_zip_members(zf)
        if "manifest.json" in members:
            return _load_v1_safetensors_zip(zf, members)
        if any(name.endswith(".ckpt") for name in members):
            return _load_legacy_modal_nf_zip(zf, members)
        raise ValueError("nf_artifact_unknown_format")
