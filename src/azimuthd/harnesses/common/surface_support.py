"""Built-in provider operations that Surface hosts use during the 0.8 transition."""
from importlib import import_module

_BY_MODULE = {
    'azimuthd.harnesses.agy.agy_accounts': ('agy_conversation_db', 'public_account_home', 'public_accounts_root', 'valid_account_id'),
    'azimuthd.harnesses.agy.agy_acp': ('is_agy_system_banner', 'strip_agy_retry_banners'),
    'azimuthd.harnesses.agy.agy_background': ('fields', 'planner_has_tool_calls'),
    'azimuthd.harnesses.agy.agy_models': ('DEFAULT_AGY_MODEL',),
    'azimuthd.harnesses.codex.app_server': ('AsyncJsonlAppServer',),
    'azimuthd.harnesses.common.availability': ('DEFAULT_EXECUTABLES', 'default_agy_model', 'reconcile_fallback_harnesses', 'run_agy_structured', 'run_codex_ephemeral_json', 'run_deepseek_http_structured', 'run_dsh_structured'),
    'azimuthd.harnesses.common.capacity': ('CAPACITY_CODES', 'Policy', 'continuation', 'error_details'),
    'azimuthd.harnesses.codex.cold_home': ('codex_credentials', 'initialize_agy_settings', 'initialize_mcp',
                                         'link_credential', 'require_private_native_paths'),
    'azimuthd.harnesses.common.custom_provider': ('base_url', 'definition', 'definitions'),
    'azimuthd.harnesses.dsh.dsh_provider': ('DEFAULT_DSH_MODEL', 'DEFAULT_DSH_PROVIDER', 'DSH_PROVIDERS', 'provider'),
    'azimuthd.harnesses.common.errors': ('TIMEOUT_CODES',),
    'azimuthd.harnesses.common.isolation': ('codex_runtime_executable',),
    'azimuthd.harnesses.common.login': ('LoginManager',),
    'azimuthd.harnesses.opencode.opencode_profile': ('sync_binding_config',),
    'azimuthd.harnesses.common.storage_autonomy': ('link_ephemeral_agy_home',),
}
_EXPORTS = {operation: module for module, names in _BY_MODULE.items() for operation in names}


def __getattr__(operation):
    module = _EXPORTS.get(operation)
    if module is None:
        raise AttributeError(operation)
    return getattr(import_module(module), operation)
