"""Stage 1 Cloud SQL learning-domain PG mirror package (S1-1 translator).

Public API exported for S1-3 apply(), S1-4 catch-up, and tests:
  - translate_dml, translate_flush_entries
  - TranslationResult, TranslatedStatement
  - LearningSchemaCatalog, TableSchema, ColumnSchema, UniqueConstraint
  - load_learning_schema, default_learning_schema
  - glob_to_posix_regex, normalize_param
  - ALLOWED_FUNCTIONS
"""
from __future__ import annotations

try:
    from pg_mirror.translate import (
        ALLOWED_FUNCTIONS,
        EXTENDED_DOMAINS,
        SUPPORTED_DOMAINS,
        ColumnSchema,
        DomainSchemaCatalog,
        LearningSchemaCatalog,
        TableSchema,
        TranslatedStatement,
        TranslationResult,
        UniqueConstraint,
        default_domain_schema,
        default_learning_schema,
        glob_to_posix_regex,
        load_domain_schema,
        load_domain_schema_from_sqlite,
        load_learning_schema,
        normalize_param,
        translate_dml,
        translate_flush_entries,
    )
except ModuleNotFoundError as _exc:  # Minimal execution-gateway image copies only pg_mirror/connect.py.
    if _exc.name != "pg_mirror.translate":
        raise

__all__ = [
    "ALLOWED_FUNCTIONS",
    "EXTENDED_DOMAINS",
    "SUPPORTED_DOMAINS",
    "ColumnSchema",
    "DomainSchemaCatalog",
    "LearningSchemaCatalog",
    "TableSchema",
    "TranslatedStatement",
    "TranslationResult",
    "UniqueConstraint",
    "default_domain_schema",
    "default_learning_schema",
    "glob_to_posix_regex",
    "load_domain_schema",
    "load_domain_schema_from_sqlite",
    "load_learning_schema",
    "normalize_param",
    "translate_dml",
    "translate_flush_entries",
]
