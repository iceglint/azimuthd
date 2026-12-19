"""Launch defaults for the native AGY CLI, without rewriting its settings."""
from pathlib import Path


def launch_environment(environ, *, projected_token=False):
    env = dict(environ)
    # AGY 1.5.32 honors "true", not "1", for this switch. Preserve an
    # explicit caller override ("false" opts back into the native updater).
    key = "AGY_CLI_DISABLE_AUTO_UPDATE"
    env[key] = "false" if env.get(key, "").strip().lower() in {"false", "0"} else "true"
    if projected_token:
        # The credential binder has already selected a file as the authority.
        # Do not force file storage for ordinary OS-keyring logins.
        env.setdefault("AGY_CLI_FORCE_FILE_TOKEN_STORAGE", "1")
    return env


def acp_command(command, env):
    home = Path(env.get("HOME") or Path.home())
    if not home.is_absolute() or any(
        arg.partition("=")[0] in ("--gemini-dir", "--gemini_dir") for arg in command
    ):
        return list(command)
    # AGY 1.5.32 diagnoses its own relative default before falling back to
    # this exact HOME-relative path. Don't resolve through host symlinks here.
    return [*command, "--gemini-dir", str(home / ".gemini")]
