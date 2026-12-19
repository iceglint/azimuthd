"""Explicit bridge from Surface host operations to the Harness runtime SPI.

The accepted symbol set is fixed by this contract, not by import paths from
Surface config. The built-in implementation stays lazy and loads only the
capability the Surface asks for.
"""
from azimuthd.core.edge.ports.harness_registry import surface_harness_support

__all__ = (
    'AsyncJsonlAppServer',
    'CAPACITY_CODES',
    'DEFAULT_AGY_MODEL',
    'DEFAULT_DSH_MODEL',
    'DEFAULT_DSH_PROVIDER',
    'DEFAULT_EXECUTABLES',
    'DSH_PROVIDERS',
    'LoginManager',
    'Policy',
    'TIMEOUT_CODES',
    'agy_conversation_db',
    'base_url',
    'codex_credentials',
    'codex_runtime_executable',
    'continuation',
    'default_agy_model',
    'definition',
    'definitions',
    'error_details',
    'fields',
    'initialize_agy_settings',
    'initialize_mcp',
    'is_agy_system_banner',
    'link_credential',
    'link_ephemeral_agy_home',
    'planner_has_tool_calls',
    'provider',
    'public_account_home',
    'public_accounts_root',
    'reconcile_fallback_harnesses',
    'require_private_native_paths',
    'run_agy_structured',
    'run_codex_ephemeral_json',
    'run_deepseek_http_structured',
    'run_dsh_structured',
    'strip_agy_retry_banners',
    'sync_binding_config',
    'valid_account_id',
)


def __getattr__(operation):
    if operation not in __all__:
        raise AttributeError(operation)
    return getattr(surface_harness_support(), operation)
