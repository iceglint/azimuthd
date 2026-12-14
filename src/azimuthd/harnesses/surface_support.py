"""Built-in provider operations that Surface hosts use during the 0.8 transition."""
from importlib import import_module

_BY_MODULE = {
    'agy_accounts': ('public_account_home', 'public_accounts_root', 'valid_account_id'),
    'agy_acp': ('is_agy_system_banner', 'strip_agy_retry_banners'),
    'agy_background': ('fields', 'planner_has_tool_calls'),
    'agy_models': ('DEFAULT_AGY_MODEL',),
    'app_server': ('AsyncJsonlAppServer',),
    'availability': ('DEFAULT_EXECUTABLES', 'default_agy_model', 'reconcile_fallback_harnesses', 'run_agy_structured', 'run_codex_ephemeral_json', 'run_deepseek_http_structured', 'run_dsh_structured'),
    'capacity': ('CAPACITY_CODES', 'Policy', 'continuation', 'error_details'),
    'cold_home': ('codex_credentials', 'initialize_mcp', 'link_credential', 'require_private_native_paths'),
    'custom_provider': ('base_url', 'definition', 'definitions'),
    'dsh_provider': ('DEFAULT_DSH_MODEL', 'DEFAULT_DSH_PROVIDER', 'DSH_PROVIDERS', 'provider'),
    'errors': ('TIMEOUT_CODES',),
    'isolation': ('codex_runtime_executable',),
    'login': ('LoginManager',),
    'opencode_profile': ('sync_binding_config',),
    'storage_autonomy': ('link_ephemeral_agy_home',),
}
_EXPORTS = {operation: module for module, names in _BY_MODULE.items() for operation in names}


def __getattr__(operation):
    module = _EXPORTS.get(operation)
    if module is None:
        raise AttributeError(operation)
    return getattr(import_module('.' + module, __package__), operation)
