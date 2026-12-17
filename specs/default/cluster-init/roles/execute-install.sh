#!/bin/bash
set -eo pipefail
umask 0022

source "${CYCLECLOUD_PROJECT_PATH}/default/files/utils.sh" || exit 1

PROJECT_DIR=$CYCLECLOUD_PROJECT_PATH
ASSETS="$PROJECT_DIR/default/files/gridengine" #JELENA: idk if i like the name of this variable
TEMPLATES="$PROJECT_DIR/default/templates/default"
. "$PROJECT_DIR/default/files/constants.sh" || fail
JETPACK_HOME=$(config cyclecloud.home "$JETPACK_HOME") || fail
JETPACK_DOWNLOADS=$(config jetpack.downloads "$JETPACK_HOME/system/chef/cache/jetpack/downloads") || fail
GE_MAKE=$(config gridengine.make "$GE_MAKE") || fail
GE_VERSION=$(config gridengine.version "$GE_VERSION") || fail
SGE_ROOT=$(config gridengine.root "$SGE_ROOT") || fail
SGE_CELL=$(config gridengine.cell "$SGE_CELL") || fail
MANAGED_FS=$(config gridengine.managed_fs "$MANAGED_FS") || fail
SHARED_BIN=$(config gridengine.shared.bin "$SHARED_BIN") || fail
SHARED_SPOOL=$(config gridengine.shared.spool "$SHARED_SPOOL") || fail
QMASTER_PORT=$(config gridengine.sge_qmaster_port "$QMASTER_PORT") || fail
EXECD_PORT=$(config gridengine.sge_execd_port "$EXECD_PORT") || fail
GE_CLUSTER=$(config gridengine.sge_cluster_name "$GE_CLUSTER") || fail
GID_RANGE=$(config gridengine.gid_range "$GID_RANGE") || fail
SPOOLING_METHOD=$(config gridengine.spooling_method "$SPOOLING_METHOD") || fail
ADMIN_GROUP=$(config gridengine.group.name "$ADMIN_GROUP") || fail
ADMIN_GID=$(config gridengine.group.gid "$ADMIN_GID") || fail
ADMIN_USER=$(config gridengine.user.name "$ADMIN_USER") || fail
ADMIN_UID=$(config gridengine.user.uid "$ADMIN_UID") || fail
ADMIN_USER_GID=$(config gridengine.user.gid "$ADMIN_GID") || fail
ADMIN_HOME=$(config gridengine.user.home "$ADMIN_HOME") || fail
ADMIN_SHELL=$(config gridengine.user.shell "$ADMIN_SHELL") || fail
ADMIN_DESCRIPTION=$(config gridengine.user.description "$ADMIN_DESCRIPTION") || fail
ADMIN_MAIL=$(config gridengine.admin_mail "$ADMIN_MAIL") || fail
SHADOW_HOST=$(config gridengine.shadow_host "$SHADOW_HOST") || fail
PACKAGE_EXTENSION=$(config gridengine.package_extension "$PACKAGE_EXTENSION") || fail
CLUSTER_NAME=$(config cyclecloud.cluster.name "") || fail
QMASTER_SPOOL=$(config gridengine.qmaster_spool_dir "$SGE_ROOT/$SGE_CELL/spool/qmaster") || fail
EXECD_SPOOL=$(config gridengine.execd_spool_dir "$SGE_ROOT/$SGE_CELL/spool") || fail
EXTERNAL_DOWNLOAD=$(config gridengine.use_external_download "$EXTERNAL_DOWNLOAD") || fail
REMOTE_PREFIX=$(config gridengine.remote_prefix "$REMOTE_PREFIX") || fail
PLATFORM_FAMILY=$(config platform_family "") || fail
VERSION_ID=$(jetpack props get os.version) || fail
EXECUTE_HOSTNAME=$(jetpack props get vm.hostname) || fail

update_hostname() {
    # Forces execute node's hostname to be updated (scalelib is blocked until the hostname is correct)
    # TODO: this installation status should be done by jetpack before cluster-inits are run
    "${CYCLECLOUD_HOME}/system/embedded/bin/python" -c "import jetpack.converge as jc; jc._send_installation_status('warning')"
}

configure_namespace() {
    local mountpoint disabled
    mountpoint=$(config cyclecloud.mounts.nfs_sched.mountpoint "") || fail
    disabled=$(config cyclecloud.mounts.nfs_sched.disabled false) || fail
    if [[ $mountpoint == /sched-main && ${disabled,,} != true ]]; then
        bash "$ASSETS/sbin/sched_namespace.sh" "$CLUSTER_NAME" || fail
    fi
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
    ln -sfnT "$SGE_ROOT/default/common/settings.sh" /etc/profile.d/sgesettings.sh || fail
    ln -sfnT "$SGE_ROOT/default/common/settings.csh" /etc/profile.d/sgesettings.csh || fail
    ln -sfnT "$SGE_ROOT/default/common/settings.sh" /etc/cluster-setup.sh || fail
    ln -sfnT "$SGE_ROOT/default/common/settings.csh" /etc/cluster-setup.csh || fail
}

configure_filesystem() {
    local root_base mount_base dir script
    create_admin

    root_base=${SGE_ROOT#/} # Remove leading /
    root_base=/${root_base%%/*}
    mount_base=/sched
    if [[ $root_base == "$mount_base" ]]; then
        echo "gridengine nfs mounted at sge_root"
        if [[ $SHARED_SPOOL != "true" ]]; then
            echo "gridengine.root and cshared.client.defaults.sched.mountpoint coincide, ignoring gridengine.shared.spool = false" >&2
        fi
        if [[ $SHARED_BIN != "true" ]]; then
            echo "gridengine.root and cshared.client.defaults.sched.mountpoint coincide, ignoring gridengine.shared.bin = false" >&2
        fi
    elif [[ $SHARED_BIN == "true" && $SHARED_SPOOL == "true" ]]; then # all shared, link root dirs
        ln -sfnT "$mount_base" "$root_base" || fail
    else # selective links
        echo "Gridengine selectively link shared dirs in sge_root"
        for dir in conf default; do
            mkdir -p "$SGE_ROOT/$dir" || fail
            chown "$ADMIN_USER:$ADMIN_GROUP" "$SGE_ROOT/$dir" || fail
            chmod 0755 "$SGE_ROOT/$dir" || fail
        done
        echo "Gridengine shared config, linking config to shared"
        for dir in default/common util host_tokens; do
            ln -sfnT "$SGE_ROOT/$dir" "$SGE_ROOT/$dir" || fail
        done
        for script in install_execd install_qmaster inst_sge SGESuspend.sh SGETerm.sh; do
            ln -sfnT "$SGE_ROOT/$script" "$SGE_ROOT/$script" || fail
        done
        if [[ $SHARED_BIN == "true" ]]; then # meaning #not shared_
            echo "Gridengine shared binaries, linking binaries to shared"
            ln -sfnT "$SGE_ROOT/bin" "$SGE_ROOT/bin" || fail
            ln -sfnT "$SGE_ROOT/utilbin" "$SGE_ROOT/utilbin" || fail
            mkdir -p "$SGE_ROOT/default/spool" || fail
            chown "$ADMIN_USER:$ADMIN_GROUP" "$SGE_ROOT/default/spool" || fail
            chmod 0755 "$SGE_ROOT/default/spool" || fail
        elif [[ $SHARED_SPOOL == "true" ]]; then
            echo "Gridengine shared spool, linking spool to shared"
            ln -sfnT "$SGE_ROOT/default/spool" "$SGE_ROOT/default/spool" || fail
        fi
    fi
    link_settings
}

install_packages() {
    local package status
    case "$PLATFORM_FAMILY" in
        rhel)
            for package in binutils hwloc; do
                if rpm -q "$package" > /dev/null; then
                    continue
                else
                    status=$?
                fi
                [[ $status == 1 ]] || fail "Cannot query package $package (rpm exit $status)"
                yum install -y "$package" || fail
            done
            ;;
        *) fail "Unsupported platform family: $PLATFORM_FAMILY" ;;
    esac
}

download_archive() {
    local archive=$1 remote_prefix
    if [[ $GE_MAKE == ge* && $GE_VERSION == *demo && $EXTERNAL_DOWNLOAD == "true" ]]; then
        mkdir -p "$JETPACK_DOWNLOADS" || fail
        remote_prefix=$(printf '%s' "$REMOTE_PREFIX" | base64 --decode) || fail
        curl --fail --location --output "$JETPACK_DOWNLOADS/$archive" "$remote_prefix$archive" || fail
    else
        jetpack download "$archive" "$JETPACK_DOWNLOADS/" --project gridengine || fail
    fi
}

install_binaries() {
    local extension=$PACKAGE_EXTENSION architecture=bin-lx-amd64 binary_dir=lx-amd64
    if [[ $GE_MAKE == sge ]]; then extension=tgz; architecture=64; binary_dir=linux-x64; fi
    mkdir -p "$SGE_ROOT" || fail
    chown "$ADMIN_UID:$ADMIN_USER_GID" "$SGE_ROOT" || fail
    chmod 0755 "$SGE_ROOT" || fail
    download_archive "$GE_MAKE-$GE_VERSION-$architecture.$extension"
    download_archive "$GE_MAKE-$GE_VERSION-common.$extension"
    if [[ ! -e $SGE_ROOT/inst_sge ]]; then
        tar -xf "$JETPACK_DOWNLOADS/$GE_MAKE-$GE_VERSION-common.$extension" -C "$SGE_ROOT" || fail
    fi
    if [[ ( $GE_MAKE != ge && $GE_MAKE != sge ) || ! -e $SGE_ROOT/bin/$binary_dir ]]; then
        tar -xf "$JETPACK_DOWNLOADS/$GE_MAKE-$GE_VERSION-$architecture.$extension" -C "$SGE_ROOT" || fail
    fi
}

template_value() {
    local value=$1
    value=${value//\\/\\\\}
    value=${value//&/\\&}
    printf '%s' "${value//|/\\|}"
}

configure_services() {
    local service template destination filters=''
    INIT_SYSTEM=systemd
    EXECD_SERVICE=sgeexecd.service
    if [[ $PLATFORM_FAMILY == rhel && ${VERSION_ID%%.*} -le 6 ]]; then
        INIT_SYSTEM=sysv
        EXECD_SERVICE=sgeexecd
        # The Chef SysV templates hardcode the cell and ports.
        filters='s|SGE_ROOT="__SGE_ROOT__"|SGE_ROOT=__SGE_ROOT__|; s|SGE_CELL="__SGE_CELL__"|SGE_CELL=default|; s|__QMASTER_PORT__|537|g; s|__EXECD_PORT__|538|g'
    fi
    for service in sgeexecd sgemasterd; do
        template="$service.service.template"
        destination="/etc/systemd/system/$service.service"
        if [[ $INIT_SYSTEM == sysv ]]; then
            template="$service.init.template"
            destination="/etc/init.d/$service"
        fi
        sed -e "$filters" \
            -e "s|__SGE_ROOT__|$(template_value "$SGE_ROOT")|g" \
            -e "s|__SGE_CELL__|$(template_value "$SGE_CELL")|g" \
            -e "s|__QMASTER_PORT__|$(template_value "$QMASTER_PORT")|g" \
            -e "s|__EXECD_PORT__|$(template_value "$EXECD_PORT")|g" \
            "$TEMPLATES/$template" > "$destination" || fail
        chown root:root "$destination" || fail
        chmod 0755 "$destination" || fail
    done
}

install_preemption_files() {
    mkdir -p /etc/acpi/events || fail
    cp "$ASSETS/conf/preempted" /etc/acpi/events/preempted || fail
    chmod 0644 /etc/acpi/events/preempted || fail
    cp "$ASSETS/sbin/preempted.sh" /etc/acpi/preempted.sh || fail
    chmod 0755 /etc/acpi/preempted.sh || fail
}

write_compnode_config() {
    mkdir -p "${COMPNODE_CONFIG%/*}" || fail
    sed -e "s|__SGE_ROOT__|$(template_value "$SGE_ROOT")|g" \
        -e "s|__QMASTER_PORT__|$(template_value "$QMASTER_PORT")|g" \
        -e "s|__EXECD_PORT__|$(template_value "$EXECD_PORT")|g" \
        -e "s|__GE_CLUSTER__|$(template_value "$GE_CLUSTER")|g" \
        -e "s|__SGE_CELL__|$(template_value "$SGE_CELL")|g" \
        -e "s|__ADMIN_USER__|$(template_value "$ADMIN_USER")|g" \
        -e "s|__QMASTER_SPOOL__|$(template_value "$QMASTER_SPOOL")|g" \
        -e "s|__EXECD_SPOOL__|$(template_value "$EXECD_SPOOL")|g" \
        -e "s|__GID_RANGE__|$(template_value "$GID_RANGE")|g" \
        -e "s|__SPOOLING_METHOD__|$(template_value "$SPOOLING_METHOD")|g" \
        -e "s|__NODE_NAME__|$(template_value "$EXECUTE_HOSTNAME")|g" \
        -e "s|__ADMIN_MAIL__|$(template_value "$ADMIN_MAIL")|g" \
        -e "s|__SHADOW_HOST__|$(template_value "$SHADOW_HOST")|g" \
        "$TEMPLATES/compnode.conf.template" > "$COMPNODE_CONFIG" || fail
    chown root:root "$COMPNODE_CONFIG" || fail
    chmod 0644 "$COMPNODE_CONFIG" || fail
}

authorize_hostname() {
    local attempt status
    execute_hostname=$(jetpack props get vm.hostname) || fail
    for attempt in 1 2 3; do
        if /bin/sh -c '. /etc/profile.d/sgesettings.sh 2>> /tmp/authorized-hostname.log >> /tmp/authorized-hostname.log &&
            qconf -se "$1" 2>> /tmp/authorized-hostname.log >> /tmp/authorized-hostname.log' sh "$execute_hostname"; then
            return 0
        else
            status=$?
        fi
        if [[ $attempt -lt 3 ]]; then sleep 30 || fail; fi
    done
    fail "gridengine node $execute_hostname not authorized yet. Exit code $status"
}

install_execd() {
    [[ ! -e /etc/gridengineexecd.installed ]] || return 0
    (
        # Match the Chef bash resource, including its installer-failure diagnostics.
        set +e
        set +o pipefail
        set -x
        if [ ! -e /etc/profile.d/sgesettings.sh ]; then
            echo Waiting for scheduler
            exit 1
        fi
        source /etc/profile.d/sgesettings.sh
        which qconf > /dev/null || exit 1
        qconf -se "$execute_hostname" > /dev/null
        if [ $? != 0 ]; then
            echo "$execute_hostname is not authorized to join the cluster yet."
            exit 2
        fi
        cd "$SGE_ROOT" || exit 1
        ./inst_sge -x -noremote -auto "$COMPNODE_CONFIG"
        if [ $? == 0 ]; then
            touch /etc/gridengineexecd.installed
            exit 0
        fi
        install_file=$(ls -t /tmp/install.* | grep -E 'install\.[0-9]+' | head -n 1)
        if [ ! -e $install_file ]; then
            echo There is no install log file 1>&2
            exit 1
        fi
        echo Here are the contents of $install_file 1>&2
        cat $install_file >&2
        exit 1
    ) || exit $?
    if [[ $INIT_SYSTEM == systemd ]]; then
        systemctl daemon-reload || fail
        systemctl enable "$EXECD_SERVICE" || fail
    else
        chkconfig --add "$EXECD_SERVICE" || fail
        chkconfig "$EXECD_SERVICE" on || fail
    fi
}

update_hostname 
configure_namespace
if [[ $MANAGED_FS == "true" ]]; then configure_filesystem; fi #we might be able to remove this - the bottom two lines looks like it could be enough 
# the two lines below are submitter logic
create_admin
link_settings  
install_packages # removed ubuntu logic bc we dont support that anymore 
if [[ $SHARED_BIN != "true" ]]; then install_binaries; fi 
configure_services 
install_preemption_files
write_compnode_config 
authorize_hostname # CHECKED UP TO HERE
install_execd

#JELENA: why do we even have a managed_fs variable? do we need it