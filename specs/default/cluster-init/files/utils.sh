#!/bin/bash

fail() {
    local errorMsg="${1-Command failed}"
    [[ -z "$errorMsg" ]] || echo -e "ERROR: $errorMsg" >&2
    exit 2
}

create_admin() {
    if ! getent group "$ADMIN_GROUP" > /dev/null; then
        groupadd --gid "$ADMIN_GID" "$ADMIN_GROUP" || fail
    fi
    if ! getent passwd "$ADMIN_USER" > /dev/null; then
        useradd -M --uid "$ADMIN_UID" --gid "$ADMIN_USER_GID" --home-dir "$ADMIN_HOME" \
            --shell "$ADMIN_SHELL" --comment "$ADMIN_DESCRIPTION" "$ADMIN_USER" || fail
    fi
}

link_settings() {
    local cell=$1
    ln -sfnT "$SGE_ROOT/$cell/common/settings.sh" /etc/profile.d/sgesettings.sh || fail
    ln -sfnT "$SGE_ROOT/$cell/common/settings.csh" /etc/profile.d/sgesettings.csh || fail
    ln -sfnT "$SGE_ROOT/$cell/common/settings.sh" /etc/cluster-setup.sh || fail
    ln -sfnT "$SGE_ROOT/$cell/common/settings.csh" /etc/cluster-setup.csh || fail
}

render_service_units() {
    local service service_name service_initfile
    for service in sgeexecd sgemasterd; do
        service_name="$service.service"
        service_initfile="/etc/systemd/system/$service_name"
        "$JETPACK_PYTHON" "$CYCLECLOUD_PROJECT_PATH/default/files/installlib.py" \
            "$service_initfile" root root "$TEMPLATES/$service_name.template" 755 \
            "SGE_ROOT=$SGE_ROOT" "SGE_CELL=$SGE_CELL" || fail
    done
}

# this function replicates the old _install.rb logic for installing Grid Engine binaries
install_binaries() {
    local extension=$PACKAGE_EXTENSION architecture=bin-lx-amd64 binary_dir=lx-amd64
    local archive remote_prefix
    if [[ $GE_MAKE == sge ]]; then extension=tgz; architecture=64; binary_dir=linux-x64; fi
    for archive in "$GE_MAKE-$GE_VERSION-$architecture.$extension" "$GE_MAKE-$GE_VERSION-common.$extension"; do
        if [[ $GE_MAKE == ge* && $GE_VERSION == *demo && $EXTERNAL_DOWNLOAD == "true" ]]; then
            #JELENA: look into if we still want to support the demo version; this might not work rn; might want to just do the jetpack download
            mkdir -p "$JETPACK_DOWNLOADS" || fail
            remote_prefix=$(printf '%s' "$REMOTE_PREFIX" | base64 --decode) || fail
            curl --fail --location --output "$JETPACK_DOWNLOADS/$archive" "$remote_prefix$archive" || fail
        else
            jetpack download "$archive" "$JETPACK_DOWNLOADS/" --project gridengine || fail
        fi
    done
    if [[ ! -e $SGE_ROOT/inst_sge ]]; then
        tar -xf "$JETPACK_DOWNLOADS/$GE_MAKE-$GE_VERSION-common.$extension" -C "$SGE_ROOT" || fail
    fi
    if [[ ( $GE_MAKE != ge && $GE_MAKE != sge ) || ! -e $SGE_ROOT/bin/$binary_dir ]]; then
        tar -xf "$JETPACK_DOWNLOADS/$GE_MAKE-$GE_VERSION-$architecture.$extension" -C "$SGE_ROOT" || fail
    fi
}

config_list() {
    jetpack config --json "${1%.*}" |
        "${CYCLECLOUD_HOME}/system/embedded/bin/python" -c '
import json, sys
value = json.load(sys.stdin).get(sys.argv[1].rsplit(".", 1)[-1])
if value is not None and value is not False and not isinstance(value, list):
    raise TypeError(sys.argv[1] + " must be a list")
print(sys.argv[2] if value is None or value is False else ",".join(value))
' "$1" "$2"
}

apply_once() {
    local marker=$1
    shift
    if [[ ! -e $STATE_DIR/$marker ]]; then
        "$@" || fail
        touch "$STATE_DIR/$marker" || fail
    fi
}

version_at_least() {
    local left=$1 right=$2 left_version right_version i count
    local -a left_parts right_parts
    [[ $left =~ ^[0-9]+(\.[0-9]+)* ]] || fail "Invalid version: $left"
    left_version=${BASH_REMATCH[0]}
    [[ $right =~ ^[0-9]+(\.[0-9]+)* ]] || fail "Invalid version: $right"
    right_version=${BASH_REMATCH[0]}
    IFS=. read -r -a left_parts <<< "$left_version" || fail
    IFS=. read -r -a right_parts <<< "$right_version" || fail
    count=${#left_parts[@]}
    if (( ${#right_parts[@]} > count )); then count=${#right_parts[@]}; fi
    for ((i=0; i<count; i++)); do
        if (( 10#${left_parts[i]:-0} > 10#${right_parts[i]:-0} )); then return 0; fi
        if (( 10#${left_parts[i]:-0} < 10#${right_parts[i]:-0} )); then return 1; fi
    done
    [[ $left == "$left_version" ]]
}
