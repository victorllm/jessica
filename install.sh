#!/bin/sh
# Jessica installer.
#
# Installs jessica from a prebuilt release, an explicit local binary, or builds
# it from this checkout, installs it into ~/.local/bin (or --bin-dir), prepares
# ~/.jessica (or --home), and can register a Jessica ACP provider with a local
# Paseo daemon. With --paseo, credentials can be imported from an existing
# dotenv file; the daemon configuration is reloaded and the provider is
# diagnosed by default.
#
# Usage: ./install.sh [options]
# Run with --help for the full option list.

set -eu

BIN_DIR="${JESSICA_BIN_DIR:-}"
DATA_DIR="${JESSICA_HOME:-}"
FORCE_CONFIG=0
WRITE_CONFIG=1
FROM_RELEASE=0
BINARY_PATH=""
USE_BINARY=0
EXPECTED_BINARY_VERSION=""
RELEASE_BASE_URL="${JESSICA_RELEASE_BASE_URL:-https://github.com/victorllm/jessica/releases/latest/download}"
RELEASE_PLATFORM=""
DOWNLOAD_DIR=""
INSTALL_SOURCE=""
PASEO=0
PASEO_HOME="${PASEO_HOME:-}"
PASEO_ENV_FILE=""
PASEO_ENV_FROM=""
PASEO_ENV_MAPS=""
PASEO_ENV_SETS=""
PASEO_ENV_CREATED=0
PASEO_LAUNCHER_KIND=""
PASEO_BACKUP=""
PASEO_RELOAD=1
PASEO_VERIFY=1
PASEO_STRICT=0
PASEO_RELOAD_RESULT=""
PASEO_VERIFY_RESULT=""
PASEO_CREDENTIALS_STATUS=""
TMP_BIN=""
TMP_COMPAT=""
TMP_PASEO_CONFIG=""
TMP_PASEO_LAUNCHER=""
TMP_PASEO_ENV=""
source_bin=""
source_version=""

usage() {
    cat <<'EOF'
Usage: install.sh [options]

Installs jessica, then prepares ~/.jessica. By default jessica is built from
this checkout; --from-release installs a prebuilt release instead, and
--binary installs an explicit local executable without rebuilding.

The installer also creates a `jessica-cli` compatibility symlink next to the
installed `jessica` binary.

Options:
  --from-release           Download and install the latest prebuilt release
                           instead of building from this checkout
  --binary <path>          Install an explicit prebuilt local binary instead
                           of building; its version must match this checkout
                           (cannot be combined with --from-release)
  --bin-dir <dir>          Install jessica here (default: ~/.local/bin)
  --home <dir>             Store configuration and runtime data here
                           (default: ~/.jessica)
  --force-config           Overwrite harness.toml, keeping a timestamped backup
  --no-config              Do not create or modify harness.toml
  --paseo                  Register a Jessica ACP provider with local Paseo
  --paseo-home <dir>       Paseo home containing config.json (default: ~/.paseo)
  --paseo-env-file <path>  Credential file read by the generated launcher
                           (default: <home>/paseo.env)
  --paseo-env-from <file>  Import provider variables from an existing dotenv
                           file into the Paseo credential file
  --paseo-env-map <SRC=DEST>
                           Map one imported variable to a Jessica credential
                           variable; may be repeated
  --paseo-env-set <KEY=VALUE>
                           Set one Jessica credential variable; may be repeated
  --no-paseo-reload        Do not run `paseo reload` after updating the config
  --no-paseo-verify        Do not run `paseo provider diagnostic jessica`
  --paseo-strict           Fail when reload, diagnostic, credential, or
                           launcher checks fail
  -h, --help               Show this help

Environment:
  JESSICA_BIN_DIR, JESSICA_HOME, PASEO_HOME
  JESSICA_RELEASE_BASE_URL Override the release download base URL
                           (default: https://github.com/victorllm/jessica/releases/latest/download)

Without --from-release or --binary, the build uses `cargo build --release
--locked -p jessica-cli`. With --from-release, the installer downloads
jessica-<platform>.tar.gz and its .sha256 file, verifies the checksum before
installing, and currently supports linux-x86_64. A checksum detects corrupted
or tampered downloads; it is not a signature. If the download fails, run
./install.sh (without --from-release) to build from source.

With --binary, install.sh skips the build and installs exactly the given
regular executable after checking that `jessica --version` matches this
checkout's workspace version. The binary is not checksum-verified, so use it
only for trusted local builds. The three install modes are mutually exclusive.

The generated harness.toml keeps runtime files under ~/.jessica:

  harness.toml       configuration (created by this installer)
  events.db          append-only event log (created on first run)
  acp-state/         ACP session index (created by this installer)
  memory.db          layered memory, if enabled in harness.toml
  skills.db          skill store, if enabled in harness.toml

With --paseo, install.sh creates a jessica-paseo launcher and merges a
`jessica` provider into the Paseo config. An existing custom launcher is kept
when found at <bin-dir>/jessica-paseo, ~/jessica-paseo, or on PATH; when it
does not pass --config itself, install.sh adds the flag to the Paseo provider
command so that ACP sessions can be resumed.

Credentials can be supplied in <home>/paseo.env. The recognized variables are
JESSICA_PROVIDER, OPENAI_API_KEY, OPENAI_BASE_URL, OPENAI_MODEL,
ANTHROPIC_API_KEY, ANTHROPIC_BASE_URL, and ANTHROPIC_MODEL. Use
--paseo-env-from to import them from an existing dotenv file; unrecognized
source names can be mapped with --paseo-env-map. Values are never printed.

After updating the Paseo config, install.sh runs `paseo reload` and
`paseo provider diagnostic jessica` when `paseo` is available. Use
--no-paseo-reload and --no-paseo-verify to skip those steps, or --paseo-strict
to turn warnings about failed checks into an installation error.

Example:

  ./install.sh --paseo \
    --paseo-env-from ~/.hermes/.env \
    --paseo-env-map DEEPSEEK_API_KEY=ANTHROPIC_API_KEY \
    --paseo-env-set JESSICA_PROVIDER=anthropic \
    --paseo-env-set ANTHROPIC_BASE_URL=https://api.deepseek.com/anthropic \
    --paseo-env-set 'ANTHROPIC_MODEL=deepseek-flash[1m]'
EOF
}

die() {
    printf 'install.sh: %s\n' "$*" >&2
    exit 1
}

note() {
    printf '%s\n' "$*"
}

expand_tilde() {
    case "$1" in
        "~") printf '%s\n' "$HOME" ;;
        "~/"*) printf '%s/%s\n' "$HOME" "${1#"~/"}" ;;
        *) printf '%s\n' "$1" ;;
    esac
}

absolute_path() {
    case "$1" in
        /*) printf '%s\n' "$1" ;;
        *) printf '%s/%s\n' "$PWD" "$1" ;;
    esac
}

trim_whitespace() {
    printf '%s' "$1" | sed 's/^[[:space:]]*//;s/[[:space:]]*$//'
}

is_paseo_env_key() {
    case "$1" in
        JESSICA_PROVIDER|OPENAI_API_KEY|OPENAI_BASE_URL|OPENAI_MODEL|ANTHROPIC_API_KEY|ANTHROPIC_BASE_URL|ANTHROPIC_MODEL)
            return 0
            ;;
        *)
            return 1
            ;;
    esac
}

disable_glob() {
    case "$-" in
        *f*)
            GLOB_WAS_SET=1
            ;;
        *)
            GLOB_WAS_SET=0
            set -f
            ;;
    esac
}

restore_glob() {
    if [ "$GLOB_WAS_SET" -eq 1 ]; then
        return 0
    fi
    set +f
}

paseo_problem() {
    if [ "$PASEO_STRICT" -eq 1 ]; then
        die "$1"
    fi
    note "warning: $1"
}

run_paseo() {
    if [ "$PASEO_HOME" = "$HOME/.paseo" ]; then
        paseo "$@"
    else
        paseo --home "$PASEO_HOME" "$@"
    fi
}

find_existing_paseo_launcher() {
    # A launcher already installed at the managed path always wins. If it is
    # generated, the caller regenerates it instead of switching to a launcher
    # in a different directory.
    if [ -e "$BIN_DIR/jessica-paseo" ]; then
        if [ -f "$BIN_DIR/jessica-paseo" ] && [ -x "$BIN_DIR/jessica-paseo" ] \
            && ! grep -Fq "Generated by Jessica's install.sh" "$BIN_DIR/jessica-paseo" 2>/dev/null; then
            printf '%s\n' "$BIN_DIR/jessica-paseo"
            return 0
        fi
        return 1
    fi

    if [ -f "$HOME/jessica-paseo" ] && [ -x "$HOME/jessica-paseo" ] \
        && ! grep -Fq "Generated by Jessica's install.sh" "$HOME/jessica-paseo" 2>/dev/null; then
        printf '%s\n' "$HOME/jessica-paseo"
        return 0
    fi

    from_path=$(command -v jessica-paseo 2>/dev/null || true)
    if [ -n "$from_path" ] && [ -f "$from_path" ] && [ -x "$from_path" ] \
        && ! grep -Fq "Generated by Jessica's install.sh" "$from_path" 2>/dev/null; then
        printf '%s\n' "$from_path"
        return 0
    fi

    return 1
}

check_paseo_launcher_version() {
    launcher=$1
    if ! grep -Fq -- "--version" "$launcher" 2>/dev/null; then
        note "warning: existing Paseo launcher $launcher does not appear to handle --version"
        return 0
    fi
    if command -v timeout >/dev/null 2>&1; then
        launcher_version=$(timeout 10 "$launcher" --version </dev/null 2>/dev/null || true)
    else
        launcher_version=$("$launcher" --version </dev/null 2>/dev/null || true)
    fi
    if [ -z "$launcher_version" ]; then
        paseo_problem "existing Paseo launcher $launcher did not answer --version"
    elif [ "$launcher_version" != "$source_version" ]; then
        paseo_problem "existing Paseo launcher reports '$launcher_version' but installed jessica is '$source_version'; update its --version branch to delegate to 'jessica --version'"
    fi
}

paseo_env_state() {
    file=$1
    [ -r "$file" ] || return 1

    provider=""
    openai_key=""
    anthropic_key=""
    cr=$(printf '\r')
    while IFS= read -r line || [ -n "$line" ]; do
        line=${line%"$cr"}
        case "$line" in
            ''|'#'*) continue ;;
            *=*) ;;
            *) continue ;;
        esac
        key=${line%%=*}
        value=${line#*=}
        key=$(trim_whitespace "$key")
        key=$(printf '%s' "$key" | sed 's/^export[[:space:]]*//')
        value=$(printf '%s' "$value" | sed 's/^[[:space:]]*//')
        case "$value" in
            \"*\") value=${value#\"}; value=${value%\"} ;;
            \'*\') value=${value#\'}; value=${value%\'} ;;
        esac
        case "$key" in
            JESSICA_PROVIDER) provider=$value ;;
            OPENAI_API_KEY) openai_key=$value ;;
            ANTHROPIC_API_KEY) anthropic_key=$value ;;
        esac
    done < "$file"

    [ -n "$provider" ] || provider=openai
    PASEO_EFFECTIVE_PROVIDER=$provider
    case "$provider" in
        openai)
            [ -n "$openai_key" ]
            ;;
        anthropic)
            [ -n "$anthropic_key" ]
            ;;
        *)
            return 2
            ;;
    esac
}

paseo_env_import() {
    source_file=$1
    dest_file=$2
    [ -n "$dest_file" ] || die "Paseo credential file path is empty"
    if [ -n "$source_file" ]; then
        [ "$source_file" != "$dest_file" ] || die "--paseo-env-from must not be the same file as the Paseo credential file"
        [ -r "$source_file" ] || die "cannot read --paseo-env-from file: $source_file"
    fi

    dest_dir=$(dirname "$dest_file")
    mkdir -p "$dest_dir" || die "failed to create Paseo credential directory: $dest_dir"

    TMP_PASEO_ENV="$dest_file.tmp.$$"
    (umask 077; : > "$TMP_PASEO_ENV") || die "failed to create temporary credential file: $TMP_PASEO_ENV"

    imported=0
    if [ -n "$source_file" ]; then
        cr=$(printf '\r')
        while IFS= read -r line || [ -n "$line" ]; do
            line=${line%"$cr"}
            case "$line" in
                ''|'#'*) continue ;;
                *=*) ;;
                *) continue ;;
            esac
            key=${line%%=*}
            value=${line#*=}
            key=$(trim_whitespace "$key")
            key=$(printf '%s' "$key" | sed 's/^export[[:space:]]*//')
            [ -n "$key" ] || continue
            value=$(printf '%s' "$value" | sed 's/^[[:space:]]*//')
            case "$value" in
                \"*\") value=${value#\"}; value=${value%\"} ;;
                \'*\') value=${value#\'}; value=${value%\'} ;;
            esac

            dest_key=""
            if is_paseo_env_key "$key"; then
                dest_key=$key
            else
                old_ifs=$IFS
                IFS='
'
                disable_glob
                for mapping in $PASEO_ENV_MAPS; do
                    [ -n "$mapping" ] || continue
                    map_source=${mapping%%=*}
                    map_dest=${mapping#*=}
                    if [ "$key" = "$map_source" ]; then
                        dest_key=$map_dest
                        break
                    fi
                done
                restore_glob
                IFS=$old_ifs
            fi
            [ -n "$dest_key" ] || continue
            printf '%s=%s\n' "$dest_key" "$value" >> "$TMP_PASEO_ENV" \
                || die "failed to write temporary credential file: $TMP_PASEO_ENV"
            imported=$((imported + 1))
        done < "$source_file"
    fi

    set_count=0
    old_ifs=$IFS
    IFS='
'
    disable_glob
    for setting in $PASEO_ENV_SETS; do
        [ -n "$setting" ] || continue
        printf '%s\n' "$setting" >> "$TMP_PASEO_ENV" \
            || die "failed to write temporary credential file: $TMP_PASEO_ENV"
        set_count=$((set_count + 1))
    done
    restore_glob
    IFS=$old_ifs

    if [ "$imported" -eq 0 ] && [ -z "$PASEO_ENV_SETS" ]; then
        rm -f "$TMP_PASEO_ENV"
        TMP_PASEO_ENV=""
        die "no recognized credential variables found in $source_file; use --paseo-env-map SRC=DEST"
    fi
    if [ "$imported" -eq 0 ] && [ -n "$source_file" ]; then
        note "warning: no recognized variables matched in $source_file; writing only --paseo-env-set values"
    fi

    chmod 600 "$TMP_PASEO_ENV" 2>/dev/null || true
    if [ -e "$dest_file" ]; then
        env_backup="$dest_file.bak.$(date +%Y%m%d%H%M%S)"
        cp -p "$dest_file" "$env_backup" || die "failed to back up $dest_file"
        note "Backed up Paseo credentials: $env_backup"
    fi
    mv -f "$TMP_PASEO_ENV" "$dest_file" || die "failed to install Paseo credentials: $dest_file"
    TMP_PASEO_ENV=""
    chmod 600 "$dest_file" 2>/dev/null || true
    note "Wrote $imported imported and $set_count explicit credential variable(s) into $dest_file (values redacted)"
}

fetch_url() {
    url=$1
    out=$2
    if command -v curl >/dev/null 2>&1; then
        case "$url" in
            https://*)
                curl -fsSL --proto '=https' --proto-redir '=https' \
                    --connect-timeout 15 --max-time 300 --retry 2 \
                    -o "$out" "$url"
                ;;
            *)
                curl -fsSL --connect-timeout 15 --max-time 300 --retry 2 \
                    -o "$out" "$url"
                ;;
        esac
    elif command -v wget >/dev/null 2>&1; then
        wget -q --tries=2 --timeout=30 -O "$out" "$url"
    else
        die "curl or wget is required for --from-release"
    fi
}

sha256_of() {
    if command -v sha256sum >/dev/null 2>&1; then
        sha256sum "$1" | awk '{print $1}'
    elif command -v shasum >/dev/null 2>&1; then
        shasum -a 256 "$1" | awk '{print $1}'
    else
        die "sha256sum or shasum is required to verify the release download"
    fi
}

detect_release_platform() {
    os_name=$(uname -s 2>/dev/null) || die "failed to detect the operating system with uname"
    arch_name=$(uname -m 2>/dev/null) || die "failed to detect the CPU architecture with uname"
    case "$os_name/$arch_name" in
        Linux/x86_64|Linux/amd64)
            printf '%s\n' "linux-x86_64"
            ;;
        *)
            die "no prebuilt release for $os_name/$arch_name; run ./install.sh (without --from-release) to build from source"
            ;;
    esac
}

verify_checksum() {
    archive=$1
    checksum_file=$2
    [ -f "$checksum_file" ] || die "checksum file not found: $checksum_file"

    expected=$(awk 'NR == 1 { print $1 }' "$checksum_file")
    [ -n "$expected" ] || die "checksum file is empty: $checksum_file"
    case "$expected" in
        *[!0-9a-fA-F]*) die "invalid SHA-256 checksum in $checksum_file" ;;
    esac
    [ "${#expected}" -eq 64 ] || die "invalid SHA-256 checksum in $checksum_file"

    expected=$(printf '%s' "$expected" | tr 'A-F' 'a-f')
    actual=$(sha256_of "$archive")
    actual=$(printf '%s' "$actual" | tr 'A-F' 'a-f')
    if [ "$actual" != "$expected" ]; then
        die "SHA-256 mismatch for $(basename "$archive"): expected $expected, got $actual; refusing to install"
    fi
    note "Verified SHA-256: $actual"
}

prepare_release() {
    RELEASE_PLATFORM=$(detect_release_platform)
    release_asset="jessica-$RELEASE_PLATFORM.tar.gz"
    DOWNLOAD_DIR=$(mktemp -d "${TMPDIR:-/tmp}/jessica-release.XXXXXX") \
        || die "failed to create a temporary directory for the release download"
    release_archive="$DOWNLOAD_DIR/$release_asset"
    release_checksum="$DOWNLOAD_DIR/$release_asset.sha256"
    release_url="$RELEASE_BASE_URL/$release_asset"

    note "Downloading $release_url"
    if ! fetch_url "$release_url" "$release_archive"; then
        die "failed to download $release_url; check your network, or run ./install.sh (without --from-release) to build from source"
    fi
    if ! fetch_url "$release_url.sha256" "$release_checksum"; then
        die "failed to download $release_url.sha256; refusing to install without a checksum; run ./install.sh (without --from-release) to build from source"
    fi

    verify_checksum "$release_archive" "$release_checksum"

    tar -xzf "$release_archive" -C "$DOWNLOAD_DIR" jessica \
        || die "failed to extract $release_asset"
    if [ -L "$DOWNLOAD_DIR/jessica" ]; then
        die "$release_asset contains a symbolic link instead of a binary"
    fi
    [ -f "$DOWNLOAD_DIR/jessica" ] || die "$release_asset does not contain a jessica binary"
    chmod 0755 "$DOWNLOAD_DIR/jessica" || die "failed to make the downloaded jessica executable"

    source_bin="$DOWNLOAD_DIR/jessica"
    INSTALL_SOURCE="prebuilt release ($RELEASE_PLATFORM, SHA-256 verified)"
}

workspace_version() {
    awk '
        /^[[:space:]]*\[workspace\.package\][[:space:]]*$/ { in_section = 1; next }
        in_section && /^[[:space:]]*\[/ { exit }
        in_section && /^[[:space:]]*version[[:space:]]*=/ {
            line = $0
            sub(/^[^=]*=[[:space:]]*"/, "", line)
            sub(/"[[:space:]]*$/, "", line)
            print line
            exit
        }
    ' "$1"
}

prepare_binary() {
    script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P) || die "cannot resolve the installer directory"
    REPO_ROOT=$script_dir
    [ -f "$REPO_ROOT/Cargo.toml" ] || die "--binary requires the Jessica checkout (Cargo.toml not found next to install.sh)"

    if [ -L "$BINARY_PATH" ]; then
        die "--binary must not be a symbolic link: $BINARY_PATH"
    fi
    if [ ! -e "$BINARY_PATH" ]; then
        die "--binary path does not exist: $BINARY_PATH"
    fi
    if [ ! -f "$BINARY_PATH" ]; then
        die "--binary path is not a regular file: $BINARY_PATH"
    fi
    if [ ! -x "$BINARY_PATH" ]; then
        die "--binary path is not executable: $BINARY_PATH"
    fi

    EXPECTED_BINARY_VERSION=$(workspace_version "$REPO_ROOT/Cargo.toml")
    [ -n "$EXPECTED_BINARY_VERSION" ] || die "cannot read [workspace.package].version from $REPO_ROOT/Cargo.toml"

    source_bin=$BINARY_PATH
    INSTALL_SOURCE="prebuilt local binary (unverified)"
}

toml_string() {
    printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'
}

write_config() {
    home_toml=$(toml_string "$DATA_DIR")

    cat > "$1" <<EOF
# Jessica harness configuration, generated by install.sh.
# Re-running install.sh keeps this file unless --force-config is used.

[events]
# Append-only event log. Required for --resume and ACP session recovery.
path = "$home_toml/events.db"

[acp]
# ACP session index. Requires [events].path.
state_dir = "$home_toml/acp-state"

[context]
# Per-request context-window compression is enabled by default. The oldest
# completed turns are replaced with one summary near the limit; trace evidence
# requires [events].path. Set enabled = false to opt out.
enabled = true
max_context_tokens = 128_000
reserve_output_tokens = 8_000
compression_threshold = 0.8
keep_recent_turns = 4
summary_max_tokens = 2_000

[memory]
# Layered memory is disabled by default; enabling it keeps its database here.
enabled = false
path = "$home_toml/memory.db"

[skills]
# Skill distillation is disabled by default; enabling it keeps its database here.
enabled = false
path = "$home_toml/skills.db"

# The built-in tool allowlist is bash, read_file, and write_file. New installs
# enable native bash behind the normal policy and approval checks. The "safe"
# profile still excludes it.
[tools.bash]
enabled = true
sandbox = "process"   # process | isolated; isolated enables OS isolation

# "auto" uses the ACP client terminal when the client advertises terminal
# support, and the local supervisor otherwise. Use "local" for strict local
# environment isolation; "acp" requires the client capability.
[tools.command]
backend = "auto"
max_terminals_per_session = 4

# To restrict the allowlist, uncomment and edit:
#
# [policy]
# allowed_tools = ["read_file", "write_file"]
EOF
}

write_paseo_env_template() {
    cat > "$1" <<'EOF'
# Provider credentials for Jessica when it is launched by Paseo.
# Fill in one provider and run `paseo reload`.
#
# JESSICA_PROVIDER=openai
# OPENAI_API_KEY=...
# OPENAI_BASE_URL=...
# OPENAI_MODEL=...
#
# JESSICA_PROVIDER=anthropic
# ANTHROPIC_API_KEY=...
# ANTHROPIC_BASE_URL=...
# ANTHROPIC_MODEL=...
EOF
}

render_paseo_launcher() {
    out=$1
    cat > "$out" <<'WRAPPER'
#!/bin/sh
# Generated by Jessica's install.sh. Re-run `install.sh --paseo` to update.
set -eu

self_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P)
if [ "${1:-}" = "--version" ] || [ "${1:-}" = "-v" ]; then
    exec "$self_dir/jessica" --version
fi

jessica_home=${JESSICA_HOME:-$HOME/.jessica}
env_file=${JESSICA_PASEO_ENV_FILE:-$jessica_home/paseo.env}

if [ -r "$env_file" ]; then
    cr=$(printf '\r')
    while IFS= read -r line || [ -n "$line" ]; do
        line=${line%"$cr"}
        case "$line" in
            ''|'#'*) continue ;;
            *=*) ;;
            *) continue ;;
        esac

        key=${line%%=*}
        value=${line#*=}
        key=${key#export }
        key=$(printf '%s' "$key" | tr -d '[:space:]')

        case "$value" in
            \"*\") value=${value#\"}; value=${value%\"} ;;
            \'*\') value=${value#\'}; value=${value%\'} ;;
        esac
        value=$(printf '%s' "$value" | sed 's/^[[:space:]]*//')

        case "$key" in
            JESSICA_PROVIDER|OPENAI_API_KEY|OPENAI_BASE_URL|OPENAI_MODEL|ANTHROPIC_API_KEY|ANTHROPIC_BASE_URL|ANTHROPIC_MODEL)
                export "$key=$value"
                ;;
        esac
    done < "$env_file"
fi

exec "$self_dir/jessica" acp --config "$jessica_home/harness.toml" "$@"
WRAPPER
}

# Print the merged Paseo config. `generated` is 1 when the launcher was created
# by this script and therefore understands JESSICA_HOME and
# JESSICA_PASEO_ENV_FILE.
merge_paseo_config() {
    config=$1
    launcher=$2
    generated=$3
    env_file=$4
    inject_config=$5

    if command -v jq >/dev/null 2>&1; then
        jq --arg command "$launcher" \
            --arg home "$DATA_DIR" \
            --arg envfile "$env_file" \
            --arg generated "$generated" \
            --arg inject "$inject_config" \
            --arg harness "$DATA_DIR/harness.toml" '
            .agents = (.agents // {})
            | .agents.providers = (.agents.providers // {})
            | .agents.providers.jessica = ((.agents.providers.jessica // {})
                | if type == "object" then . else error("agents.providers.jessica is not an object") end)
            | .agents.providers.jessica.extends = "acp"
            | .agents.providers.jessica.label = "Jessica"
            | .agents.providers.jessica.description = "Deterministic Rust agent runtime"
            | .agents.providers.jessica.command =
                if $inject == "1" then [$command, "--config", $harness] else [$command] end
            | .agents.providers.jessica.supportsMcpServers = true
            | .agents.providers.jessica.additionalModels = (.agents.providers.jessica.additionalModels // [])
            | if $generated == "1" then
                  .agents.providers.jessica.env = ((.agents.providers.jessica.env // {}) + {
                      "JESSICA_HOME": $home,
                      "JESSICA_PASEO_ENV_FILE": $envfile
                  })
              else .
              end
        ' "$config"
    else
        python3 - "$config" "$launcher" "$generated" "$DATA_DIR" "$env_file" "$inject_config" <<'PY'
import json
import os
import sys

path, launcher, generated, jessica_home, env_file, inject_config = sys.argv[1:7]
with open(path, encoding="utf-8") as handle:
    config = json.load(handle)

agents = config.setdefault("agents", {})
if not isinstance(agents, dict):
    raise SystemExit("agents is not an object")
providers = agents.setdefault("providers", {})
if not isinstance(providers, dict):
    raise SystemExit("agents.providers is not an object")
entry = providers.setdefault("jessica", {})
if not isinstance(entry, dict):
    raise SystemExit("agents.providers.jessica is not an object")

entry["extends"] = "acp"
entry["label"] = "Jessica"
entry["description"] = "Deterministic Rust agent runtime"
if inject_config == "1":
    entry["command"] = [launcher, "--config", os.path.join(jessica_home, "harness.toml")]
else:
    entry["command"] = [launcher]
entry["supportsMcpServers"] = True
entry.setdefault("additionalModels", [])

if generated == "1":
    environment = entry.get("env", {})
    if not isinstance(environment, dict):
        raise SystemExit("agents.providers.jessica.env is not an object")
    environment["JESSICA_HOME"] = jessica_home
    environment["JESSICA_PASEO_ENV_FILE"] = env_file
    entry["env"] = environment

json.dump(config, sys.stdout, indent=2, ensure_ascii=False)
sys.stdout.write("\n")
PY
    fi
}

cleanup() {
    if [ -n "$TMP_BIN" ] && [ -f "$TMP_BIN" ]; then
        rm -f "$TMP_BIN"
    fi
    if [ -n "$TMP_COMPAT" ] && { [ -L "$TMP_COMPAT" ] || [ -e "$TMP_COMPAT" ]; }; then
        rm -f "$TMP_COMPAT"
    fi
    if [ -n "$TMP_PASEO_CONFIG" ] && [ -f "$TMP_PASEO_CONFIG" ]; then
        rm -f "$TMP_PASEO_CONFIG"
    fi
    if [ -n "$TMP_PASEO_LAUNCHER" ] && [ -f "$TMP_PASEO_LAUNCHER" ]; then
        rm -f "$TMP_PASEO_LAUNCHER"
    fi
    if [ -n "$TMP_PASEO_ENV" ] && [ -f "$TMP_PASEO_ENV" ]; then
        rm -f "$TMP_PASEO_ENV"
    fi
    if [ -n "$DOWNLOAD_DIR" ] && [ -d "$DOWNLOAD_DIR" ]; then
        rm -rf "$DOWNLOAD_DIR"
    fi
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
trap 'exit 129' HUP

while [ $# -gt 0 ]; do
    case "$1" in
        --bin-dir)
            [ $# -ge 2 ] || die "--bin-dir requires a value"
            BIN_DIR=$2
            shift 2
            ;;
        --bin-dir=*)
            BIN_DIR=${1#*=}
            shift
            ;;
        --home)
            [ $# -ge 2 ] || die "--home requires a value"
            DATA_DIR=$2
            shift 2
            ;;
        --home=*)
            DATA_DIR=${1#*=}
            shift
            ;;
        --from-release)
            FROM_RELEASE=1
            shift
            ;;
        --binary)
            [ $# -ge 2 ] || die "--binary requires a path"
            BINARY_PATH=$2
            USE_BINARY=1
            shift 2
            ;;
        --binary=*)
            BINARY_PATH=${1#*=}
            USE_BINARY=1
            shift
            ;;
        --force-config)
            FORCE_CONFIG=1
            shift
            ;;
        --no-config)
            WRITE_CONFIG=0
            shift
            ;;
        --paseo)
            PASEO=1
            shift
            ;;
        --paseo-home)
            [ $# -ge 2 ] || die "--paseo-home requires a value"
            PASEO_HOME=$2
            PASEO=1
            shift 2
            ;;
        --paseo-home=*)
            PASEO_HOME=${1#*=}
            PASEO=1
            shift
            ;;
        --paseo-env-file)
            [ $# -ge 2 ] || die "--paseo-env-file requires a value"
            PASEO_ENV_FILE=$2
            PASEO=1
            shift 2
            ;;
        --paseo-env-file=*)
            PASEO_ENV_FILE=${1#*=}
            PASEO=1
            shift
            ;;
        --paseo-env-from)
            [ $# -ge 2 ] || die "--paseo-env-from requires a path"
            PASEO_ENV_FROM=$2
            PASEO=1
            shift 2
            ;;
        --paseo-env-from=*)
            PASEO_ENV_FROM=${1#*=}
            PASEO=1
            shift
            ;;
        --paseo-env-map)
            [ $# -ge 2 ] || die "--paseo-env-map requires SRC=DEST"
            case "$2" in
                *=*) ;;
                *) die "--paseo-env-map requires SRC=DEST" ;;
            esac
            PASEO_ENV_MAPS="${PASEO_ENV_MAPS}$2
"
            PASEO=1
            shift 2
            ;;
        --paseo-env-map=*)
            map_value=${1#*=}
            case "$map_value" in
                *=*) ;;
                *) die "--paseo-env-map requires SRC=DEST" ;;
            esac
            PASEO_ENV_MAPS="${PASEO_ENV_MAPS}${map_value}
"
            PASEO=1
            shift
            ;;
        --paseo-env-set)
            [ $# -ge 2 ] || die "--paseo-env-set requires KEY=VALUE"
            case "$2" in
                *=*) ;;
                *) die "--paseo-env-set requires KEY=VALUE" ;;
            esac
            PASEO_ENV_SETS="${PASEO_ENV_SETS}$2
"
            PASEO=1
            shift 2
            ;;
        --paseo-env-set=*)
            set_value=${1#*=}
            case "$set_value" in
                *=*) ;;
                *) die "--paseo-env-set requires KEY=VALUE" ;;
            esac
            PASEO_ENV_SETS="${PASEO_ENV_SETS}${set_value}
"
            PASEO=1
            shift
            ;;
        --no-paseo-reload)
            PASEO_RELOAD=0
            shift
            ;;
        --no-paseo-verify)
            PASEO_VERIFY=0
            shift
            ;;
        --paseo-strict)
            PASEO_STRICT=1
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            die "unknown option: $1 (try --help)"
            ;;
    esac
done

[ -n "${HOME:-}" ] || die "HOME must be set"
[ -n "$BIN_DIR" ] || BIN_DIR="$HOME/.local/bin"
[ -n "$DATA_DIR" ] || DATA_DIR="$HOME/.jessica"
if [ "$PASEO" -eq 1 ]; then
    [ -n "$PASEO_HOME" ] || PASEO_HOME="$HOME/.paseo"
fi

if [ "$USE_BINARY" -eq 1 ]; then
    [ -n "$BINARY_PATH" ] || die "--binary requires a non-empty path"
    if [ "$FROM_RELEASE" -eq 1 ]; then
        die "--binary cannot be combined with --from-release"
    fi
fi

BIN_DIR=$(expand_tilde "$BIN_DIR")
DATA_DIR=$(expand_tilde "$DATA_DIR")
BIN_DIR=$(absolute_path "$BIN_DIR")
DATA_DIR=$(absolute_path "$DATA_DIR")

if [ "$USE_BINARY" -eq 1 ]; then
    BINARY_PATH=$(expand_tilde "$BINARY_PATH")
    BINARY_PATH=$(absolute_path "$BINARY_PATH")
fi
if [ -n "$PASEO_HOME" ]; then
    PASEO_HOME=$(expand_tilde "$PASEO_HOME")
    PASEO_HOME=$(absolute_path "$PASEO_HOME")
fi
if [ -n "$PASEO_ENV_FILE" ]; then
    PASEO_ENV_FILE=$(expand_tilde "$PASEO_ENV_FILE")
    PASEO_ENV_FILE=$(absolute_path "$PASEO_ENV_FILE")
fi
if [ -n "$PASEO_ENV_FROM" ]; then
    PASEO_ENV_FROM=$(expand_tilde "$PASEO_ENV_FROM")
    PASEO_ENV_FROM=$(absolute_path "$PASEO_ENV_FROM")
    [ -f "$PASEO_ENV_FROM" ] && [ -r "$PASEO_ENV_FROM" ] \
        || die "cannot read --paseo-env-from file: $PASEO_ENV_FROM"
fi

if [ "$PASEO" -eq 1 ] && [ -z "$PASEO_ENV_FILE" ] \
    && { [ -n "$PASEO_ENV_FROM" ] || [ -n "$PASEO_ENV_MAPS" ] || [ -n "$PASEO_ENV_SETS" ]; }; then
    PASEO_ENV_FILE="$DATA_DIR/paseo.env"
fi

[ -n "$BIN_DIR" ] || die "--bin-dir must not be empty"
[ -n "$DATA_DIR" ] || die "--home must not be empty"
case "$BIN_DIR$DATA_DIR$PASEO_HOME$PASEO_ENV_FILE$PASEO_ENV_FROM$BINARY_PATH" in
    *'
'*) die "paths must not contain newlines" ;;
esac

if [ -n "$PASEO_ENV_MAPS" ] && [ -z "$PASEO_ENV_FROM" ]; then
    die "--paseo-env-map requires --paseo-env-from"
fi

if [ -n "$PASEO_ENV_MAPS" ]; then
    old_ifs=$IFS
    IFS='
'
    disable_glob
    for mapping in $PASEO_ENV_MAPS; do
        [ -n "$mapping" ] || continue
        map_source=${mapping%%=*}
        map_dest=${mapping#*=}
        [ -n "$map_source" ] || die "--paseo-env-map source must not be empty"
        case "$map_source" in
            *[!A-Za-z0-9_]*) die "invalid --paseo-env-map source key: $map_source" ;;
        esac
        is_paseo_env_key "$map_dest" \
            || die "--paseo-env-map destination must be one of: JESSICA_PROVIDER, OPENAI_API_KEY, OPENAI_BASE_URL, OPENAI_MODEL, ANTHROPIC_API_KEY, ANTHROPIC_BASE_URL, ANTHROPIC_MODEL"
    done
    restore_glob
    IFS=$old_ifs
fi

if [ -n "$PASEO_ENV_SETS" ]; then
    old_ifs=$IFS
    IFS='
'
    disable_glob
    for setting in $PASEO_ENV_SETS; do
        [ -n "$setting" ] || continue
        set_key=${setting%%=*}
        set_value=${setting#*=}
        is_paseo_env_key "$set_key" \
            || die "--paseo-env-set key must be one of: JESSICA_PROVIDER, OPENAI_API_KEY, OPENAI_BASE_URL, OPENAI_MODEL, ANTHROPIC_API_KEY, ANTHROPIC_BASE_URL, ANTHROPIC_MODEL"
        case "$set_value" in
            *'
'*) die "--paseo-env-set values must not contain newlines" ;;
        esac
    done
    restore_glob
    IFS=$old_ifs
fi

if [ "$PASEO" -eq 1 ] && [ "$WRITE_CONFIG" -eq 0 ]; then
    die "--paseo cannot be combined with --no-config"
fi

if [ "$PASEO" -eq 1 ]; then
    [ -f "$PASEO_HOME/config.json" ] || die "Paseo config not found: $PASEO_HOME/config.json (start Paseo once or pass --paseo-home)"
    if ! command -v jq >/dev/null 2>&1 && ! command -v python3 >/dev/null 2>&1; then
        die "--paseo requires jq or python3 to update the Paseo config"
    fi
fi

RELEASE_BASE_URL=${RELEASE_BASE_URL%/}
[ -n "$RELEASE_BASE_URL" ] || die "JESSICA_RELEASE_BASE_URL must not be empty"
case "$RELEASE_BASE_URL" in
    *'
'*) die "JESSICA_RELEASE_BASE_URL must not contain newlines" ;;
esac

if [ "$FROM_RELEASE" -eq 1 ]; then
    prepare_release
elif [ "$USE_BINARY" -eq 1 ]; then
    prepare_binary
else
    script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd -P) || die "cannot resolve the installer directory"
    REPO_ROOT=$script_dir
    [ -f "$REPO_ROOT/Cargo.toml" ] || die "install.sh must be run from the Jessica checkout (Cargo.toml not found)"
    [ -f "$REPO_ROOT/jessica-cli/Cargo.toml" ] || die "install.sh must be run from the Jessica checkout (jessica-cli not found)"

    find_cargo() {
        if command -v cargo >/dev/null 2>&1; then
            return 0
        fi
        if [ -f "$HOME/.cargo/env" ]; then
            . "$HOME/.cargo/env"
        fi
        command -v cargo >/dev/null 2>&1 || die "cargo was not found; install Rust from https://rustup.rs or add cargo to PATH"
    }

    find_cargo

    note "Building jessica (release) from $REPO_ROOT"
    if ! ( cd "$REPO_ROOT" && cargo build --release --locked -p jessica-cli ); then
        die "cargo build failed"
    fi

    target_dir=$(
        cd "$REPO_ROOT" || exit 1
        cargo metadata --format-version 1 --no-deps --manifest-path "$REPO_ROOT/Cargo.toml" 2>/dev/null \
            | sed -n 's/.*"target_directory":"\([^"]*\)".*/\1/p' \
            | head -n 1
    ) || true
    [ -n "$target_dir" ] || target_dir="$REPO_ROOT/target"
    source_bin="$target_dir/release/jessica"

    [ -f "$source_bin" ] || die "build did not produce $source_bin"
    [ -x "$source_bin" ] || chmod 0755 "$source_bin"
    INSTALL_SOURCE="local build"
fi

if ! source_version=$("$source_bin" --version 2>/dev/null); then
    die "the jessica binary from the $INSTALL_SOURCE cannot run on this system"
fi
case "$source_version" in
    "jessica "*) ;;
    *) die "unexpected --version output from the $INSTALL_SOURCE: $source_version" ;;
esac
if [ "$USE_BINARY" -eq 1 ] && [ "$source_version" != "jessica $EXPECTED_BINARY_VERSION" ]; then
    die "--binary version mismatch: expected \"jessica $EXPECTED_BINARY_VERSION\" from $REPO_ROOT/Cargo.toml, got \"$source_version\""
fi
note "Using $source_version from the $INSTALL_SOURCE"

# --- Prepare ~/.jessica and the configuration -----------------------------

mkdir -p "$DATA_DIR" || die "failed to create $DATA_DIR"
chmod 700 "$DATA_DIR" 2>/dev/null || true

config_path="$DATA_DIR/harness.toml"

if [ "$WRITE_CONFIG" -eq 1 ]; then
    mkdir -p "$DATA_DIR/acp-state" || die "failed to create $DATA_DIR/acp-state"
    chmod 700 "$DATA_DIR/acp-state" 2>/dev/null || true

    if [ -f "$config_path" ] && [ "$FORCE_CONFIG" -eq 0 ]; then
        note "Keeping existing configuration: $config_path"
    else
        if [ -f "$config_path" ]; then
            backup_path="$config_path.bak.$(date +%Y%m%d%H%M%S)"
            cp -p "$config_path" "$backup_path" || die "failed to back up $config_path"
            note "Backed up configuration to $backup_path"
        fi

        tmp_config="$DATA_DIR/.harness.toml.$$"
        if ! write_config "$tmp_config"; then
            rm -f "$tmp_config"
            die "failed to write $config_path"
        fi
        chmod 600 "$tmp_config" 2>/dev/null || true
        mv -f "$tmp_config" "$config_path" || {
            rm -f "$tmp_config"
            die "failed to install $config_path"
        }
        note "Created configuration: $config_path"
    fi
fi

# --- Install the binary atomically ----------------------------------------

mkdir -p "$BIN_DIR" || die "failed to create $BIN_DIR"
installed_bin="$BIN_DIR/jessica"
TMP_BIN="$BIN_DIR/.jessica.$$"

cp "$source_bin" "$TMP_BIN" || die "failed to copy jessica into $BIN_DIR"
chmod 0755 "$TMP_BIN" || die "failed to make $TMP_BIN executable"
mv -f "$TMP_BIN" "$installed_bin" || die "failed to install $installed_bin"
TMP_BIN=""

# Task 7.0b: keep the old command name as a compatibility entry for at least
# one release cycle. The relative target keeps the pair working if BIN_DIR is
# moved as a whole.
compat_bin="$BIN_DIR/jessica-cli"
TMP_COMPAT="$BIN_DIR/.jessica-cli.$$"
rm -f "$TMP_COMPAT"
ln -s jessica "$TMP_COMPAT" || die "failed to create $compat_bin"
mv -f "$TMP_COMPAT" "$compat_bin" || die "failed to install $compat_bin"
TMP_COMPAT=""

# --- Optional local Paseo integration -------------------------------------

if [ "$PASEO" -eq 1 ]; then
    paseo_config="$PASEO_HOME/config.json"
    generated_launcher=0
    inject_config=0
    existing_launcher=""

    if existing_launcher=$(find_existing_paseo_launcher); then
        paseo_launcher=$existing_launcher
        PASEO_LAUNCHER_KIND="existing"
        note "Keeping existing Paseo launcher: $paseo_launcher"
        if grep -Fq -- "--config" "$paseo_launcher" 2>/dev/null; then
            note "Existing launcher already supplies --config; leaving the provider command unchanged"
        else
            inject_config=1
            note "Paseo will pass --config \"$config_path\" to the existing launcher"
        fi
        if [ -n "$PASEO_ENV_FILE" ]; then
            note "warning: the kept launcher supplies its own credentials; --paseo-env-file is not read by it"
        fi
        check_paseo_launcher_version "$paseo_launcher"
    else
        paseo_launcher="$BIN_DIR/jessica-paseo"
        generated_launcher=1
        PASEO_LAUNCHER_KIND="generated"
        if [ -e "$paseo_launcher" ] && [ ! -f "$paseo_launcher" ]; then
            die "Paseo launcher path is not a regular file: $paseo_launcher"
        fi

        TMP_PASEO_LAUNCHER="$BIN_DIR/.jessica-paseo.$$"
        if ! render_paseo_launcher "$TMP_PASEO_LAUNCHER"; then
            rm -f "$TMP_PASEO_LAUNCHER"
            TMP_PASEO_LAUNCHER=""
            die "failed to create $paseo_launcher"
        fi
        chmod 0755 "$TMP_PASEO_LAUNCHER" || {
            rm -f "$TMP_PASEO_LAUNCHER"
            TMP_PASEO_LAUNCHER=""
            die "failed to make $paseo_launcher executable"
        }
        mv -f "$TMP_PASEO_LAUNCHER" "$paseo_launcher" || die "failed to install $paseo_launcher"
        TMP_PASEO_LAUNCHER=""
        note "Created Paseo launcher: $paseo_launcher"
    fi

    if [ -z "$PASEO_ENV_FILE" ] && [ "$generated_launcher" -eq 1 ]; then
        PASEO_ENV_FILE="$DATA_DIR/paseo.env"
    fi
    if [ -n "$PASEO_ENV_FILE" ] && [ -L "$PASEO_ENV_FILE" ]; then
        die "Paseo credential path must not be a symbolic link: $PASEO_ENV_FILE"
    fi
    if [ -n "$PASEO_ENV_FILE" ] && [ -e "$PASEO_ENV_FILE" ] && [ ! -f "$PASEO_ENV_FILE" ]; then
        die "Paseo credential path is not a regular file: $PASEO_ENV_FILE"
    fi

    if [ -n "$PASEO_ENV_FROM" ] || [ -n "$PASEO_ENV_SETS" ]; then
        [ -n "$PASEO_ENV_FILE" ] || die "internal error: Paseo credential file path is empty"
        paseo_env_import "$PASEO_ENV_FROM" "$PASEO_ENV_FILE"
    elif [ "$generated_launcher" -eq 1 ] && [ ! -e "$PASEO_ENV_FILE" ]; then
        mkdir -p "$(dirname "$PASEO_ENV_FILE")" \
            || die "failed to create Paseo credential directory for $PASEO_ENV_FILE"
        if ! write_paseo_env_template "$PASEO_ENV_FILE"; then
            rm -f "$PASEO_ENV_FILE"
            die "failed to create $PASEO_ENV_FILE"
        fi
        chmod 600 "$PASEO_ENV_FILE" 2>/dev/null || true
        PASEO_ENV_CREATED=1
        note "Created Paseo credential template: $PASEO_ENV_FILE"
    fi

    if [ "$generated_launcher" -eq 1 ]; then
        if paseo_env_state "$PASEO_ENV_FILE"; then
            PASEO_CREDENTIALS_STATUS="configured ($PASEO_EFFECTIVE_PROVIDER)"
        else
            credential_status=$?
            if [ "$credential_status" -eq 2 ]; then
                PASEO_CREDENTIALS_STATUS="unsupported provider: $PASEO_EFFECTIVE_PROVIDER"
                paseo_problem "Paseo credential file $PASEO_ENV_FILE names an unsupported provider: $PASEO_EFFECTIVE_PROVIDER"
            else
                PASEO_CREDENTIALS_STATUS="missing"
                paseo_problem "Paseo credential file $PASEO_ENV_FILE has no active provider credentials; prompts will fail until you fill it and run paseo reload"
            fi
        fi
    else
        PASEO_CREDENTIALS_STATUS="managed by existing launcher"
    fi

    backup_path="$paseo_config.bak.$(date +%Y%m%d%H%M%S)"
    cp -p "$paseo_config" "$backup_path" || die "failed to back up $paseo_config"
    PASEO_BACKUP=$backup_path

    TMP_PASEO_CONFIG="$PASEO_HOME/.config.json.$$"
    if ! merge_paseo_config "$paseo_config" "$paseo_launcher" "$generated_launcher" "$PASEO_ENV_FILE" "$inject_config" > "$TMP_PASEO_CONFIG"; then
        rm -f "$TMP_PASEO_CONFIG"
        TMP_PASEO_CONFIG=""
        die "failed to update Paseo config: $paseo_config"
    fi
    [ -s "$TMP_PASEO_CONFIG" ] || {
        rm -f "$TMP_PASEO_CONFIG"
        TMP_PASEO_CONFIG=""
        die "Paseo config merge produced an empty file"
    }
    chmod 600 "$TMP_PASEO_CONFIG" 2>/dev/null || true
    mv -f "$TMP_PASEO_CONFIG" "$paseo_config" || {
        rm -f "$TMP_PASEO_CONFIG"
        TMP_PASEO_CONFIG=""
        die "failed to install $paseo_config"
    }
    TMP_PASEO_CONFIG=""

    paseo_available=0
    if command -v paseo >/dev/null 2>&1; then
        paseo_available=1
    fi

    if [ "$PASEO_RELOAD" -eq 1 ]; then
        if [ "$paseo_available" -eq 1 ]; then
            note "Reloading Paseo configuration"
            if run_paseo reload; then
                PASEO_RELOAD_RESULT="succeeded"
            else
                PASEO_RELOAD_RESULT="failed"
                paseo_problem "paseo reload failed; run the manual command shown below"
            fi
        else
            PASEO_RELOAD_RESULT="skipped (paseo not found)"
            paseo_problem "paseo was not found; cannot reload the Paseo configuration"
        fi
    else
        PASEO_RELOAD_RESULT="skipped (--no-paseo-reload)"
    fi

    if [ "$PASEO_VERIFY" -eq 1 ]; then
        if [ "$paseo_available" -eq 1 ]; then
            note "Verifying Paseo provider jessica"
            if run_paseo provider diagnostic jessica; then
                PASEO_VERIFY_RESULT="ok"
            else
                PASEO_VERIFY_RESULT="failed"
                paseo_problem "paseo provider diagnostic jessica failed"
            fi
        else
            PASEO_VERIFY_RESULT="skipped (paseo not found)"
            if [ "$PASEO_RELOAD" -eq 0 ]; then
                paseo_problem "paseo was not found; cannot verify the Paseo provider"
            fi
        fi
    else
        PASEO_VERIFY_RESULT="skipped (--no-paseo-verify)"
    fi
fi

# --- Report ---------------------------------------------------------------

note ""
note "Installed $source_version"
note "  source: $INSTALL_SOURCE"
note "  binary: $installed_bin"
note "  compatibility: $compat_bin -> jessica"
if [ "$WRITE_CONFIG" -eq 1 ]; then
    note "  config: $config_path"
fi
note "  data:   $DATA_DIR"

case ":$PATH:" in
    *":$BIN_DIR:"*) ;;
    *)
        note ""
        note "Add $BIN_DIR to PATH, for example:"
        note "  export PATH=\"$BIN_DIR:\$PATH\""
        ;;
esac

note ""
note "Set OPENAI_API_KEY (and optionally OPENAI_BASE_URL / OPENAI_MODEL), then:"
if [ "$WRITE_CONFIG" -eq 1 ]; then
    note "  jessica --config \"$config_path\" \"your prompt\""
    note "  jessica acp --config \"$config_path\""
else
    note "  jessica --config <your-config> \"your prompt\""
    note "  jessica acp --config <your-config>"
fi

if [ "$PASEO" -eq 1 ]; then
    note ""
    note "Paseo integration"
    note "  config:   $paseo_config"
    note "  launcher: $paseo_launcher ($PASEO_LAUNCHER_KIND)"
    if [ "$inject_config" -eq 1 ]; then
        note "  arguments: --config \"$config_path\""
    fi
    note "  backup:   $PASEO_BACKUP"
    note "  credentials: $PASEO_CREDENTIALS_STATUS"
    if [ "$PASEO_ENV_CREATED" -eq 1 ]; then
        note "               $PASEO_ENV_FILE is a template; fill in provider settings"
    elif [ "$generated_launcher" -eq 1 ]; then
        note "               file: $PASEO_ENV_FILE"
    fi
    note "  reload:   $PASEO_RELOAD_RESULT"
    note "  verify:   $PASEO_VERIFY_RESULT"

    paseo_cmd="paseo"
    if [ "$PASEO_HOME" != "$HOME/.paseo" ]; then
        paseo_cmd="paseo --home \"$PASEO_HOME\""
    fi
    reload_manual=0
    verify_manual=0
    case "$PASEO_RELOAD_RESULT" in
        failed|"skipped (paseo not found)") reload_manual=1 ;;
    esac
    case "$PASEO_VERIFY_RESULT" in
        failed|"skipped (paseo not found)") verify_manual=1 ;;
    esac
    if [ "$reload_manual" -eq 1 ] || [ "$verify_manual" -eq 1 ]; then
        note ""
        note "Manual Paseo commands:"
        if [ "$reload_manual" -eq 1 ]; then
            note "  $paseo_cmd reload"
        fi
        if [ "$verify_manual" -eq 1 ]; then
            note "  $paseo_cmd provider diagnostic jessica"
        fi
    fi
fi
