#!/bin/bash
set -eo pipefail

# Match the Chef process default for directories and files without explicit modes.
umask 0022

source "${CYCLECLOUD_PROJECT_PATH}/default/files/utils.sh" || exit 1

PROJECT_DIR=$CYCLECLOUD_PROJECT_PATH
ASSETS="$PROJECT_DIR/default/files/gridengine"
TEMPLATES="$PROJECT_DIR/default/templates/default"
. "$PROJECT_DIR/default/files/constants.sh" || fail
JETPACK_HOME=$(config cyclecloud.home "$JETPACK_HOME") || fail
BOOTSTRAP=$(config cyclecloud.bootstrap "$JETPACK_HOME/system/bootstrap") || fail
STATE_DIR=$(config cyclecloud.chefstate "$JETPACK_HOME/config/chefstate") || fail
JETPACK_DOWNLOADS=$(config jetpack.downloads "$JETPACK_HOME/system/chef/cache/jetpack/downloads") || fail
GE_MAKE=$(config gridengine.make "$GE_MAKE") || fail
GE_VERSION=$(config gridengine.version "$GE_VERSION") || fail
SGE_ROOT=$(config gridengine.root "$SGE_ROOT") || fail
SGE_CELL=$(config gridengine.cell "$SGE_CELL") || fail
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
IGNORE_FQDN=$(config gridengine.ignore_fqdn "$IGNORE_FQDN") || fail
SLOT_TYPE=$(config gridengine.slot_type "$SLOT_TYPE") || fail
INSTALLER=$(config gridengine.installer "$INSTALLER") || fail
PACKAGE_EXTENSION=$(config gridengine.package_extension "$PACKAGE_EXTENSION") || fail
SERVICE_STATUS_ROUTING_KEY=$(config cyclecloud.service_status.routing_key "$SERVICE_STATUS_ROUTING_KEY") || fail
IDLE_TIMEOUT=$(config gridengine.idle_timeout "$IDLE_TIMEOUT") || fail
CLUSTER_NAME=$(config cyclecloud.cluster.name "") || fail
QMASTER_SPOOL=$(config gridengine.qmaster_spool_dir "$SGE_ROOT/$SGE_CELL/spool/qmaster") || fail
EXECD_SPOOL=$(config gridengine.execd_spool_dir "$SGE_ROOT/$SGE_CELL/spool") || fail
EXTERNAL_DOWNLOAD=$(config gridengine.use_external_download "$EXTERNAL_DOWNLOAD") || fail
REMOTE_PREFIX=$(config gridengine.remote_prefix "$REMOTE_PREFIX") || fail
NODE_NAME=$(jetpack props get vm.fqdn "") || fail
JETPACK_VERSION=$(jetpack --version) || fail
PLATFORM_FAMILY=$(config platform_family "") || fail
VERSION_ID=$(jetpack props get os.version "") || fail
RELEVANT_COMPLEXES=$(config_list gridengine.relevant_complexes "$RELEVANT_COMPLEXES") || fail

install_packages() {
    case "$PLATFORM_FAMILY" in
        rhel)
            yum install -y binutils || fail
            yum install -y hwloc || fail
            yum install -y epel-release || fail # Install EPEL for jemalloc
            yum install -y jemalloc || fail # jemalloc depends on EPEL
            ;;
        *) fail "Unsupported platform family: $PLATFORM_FAMILY" ;;
    esac
}

configure_namespace() {
    local mountpoint disabled
    mountpoint=$(config cyclecloud.mounts.nfs_sched.mountpoint "") ||
        fail
    disabled=$(config cyclecloud.mounts.nfs_sched.disabled false) ||
        fail
    if [[ $mountpoint == /sched-main && ${disabled,,} != true ]]; then
        bash "$ASSETS/sbin/sched_namespace.sh" "$CLUSTER_NAME" || fail
    fi
}

create_admin() {
    local status
    getent group "$ADMIN_GROUP" > /dev/null || {
        status=$?
        [[ $status == 2 ]] || fail "Cannot look up group $ADMIN_GROUP (getent exit $status)"
        groupadd --gid "$ADMIN_GID" "$ADMIN_GROUP" || fail
    }
    getent passwd "$ADMIN_USER" > /dev/null || {
        status=$?
        [[ $status == 2 ]] || fail "Cannot look up user $ADMIN_USER (getent exit $status)"
        useradd -M --uid "$ADMIN_UID" --gid "$ADMIN_USER_GID" --home-dir "$ADMIN_HOME" \
            --shell "$ADMIN_SHELL" --comment "$ADMIN_DESCRIPTION" "$ADMIN_USER" ||
            fail
    }
}

download_archive() {
    local archive=$1 remote_prefix
    #JELENA: this part is sus, we do not support the demo version anymore, which i think is what this external download is doing; might just want jetpack download
    if [[ $GE_MAKE == ge && $GE_VERSION == *demo && $EXTERNAL_DOWNLOAD == "true" ]]; then
        [[ -n $REMOTE_PREFIX && $REMOTE_PREFIX != None ]] || fail "External download prefix is missing"
        remote_prefix=$(printf '%s' "$REMOTE_PREFIX" | base64 --decode) || fail
        curl --fail --location --output "$JETPACK_DOWNLOADS/$archive" "$remote_prefix$archive" ||
            fail
    else
        jetpack download "$archive" "$JETPACK_DOWNLOADS/" --project gridengine || fail
    fi
}

# this function replicates the old _install.rb logic for installing Grid Engine binaries
install_binaries() {
    local extension=$PACKAGE_EXTENSION architecture=bin-lx-amd64 binary_dir=lx-amd64
    if [[ $GE_MAKE == sge ]]; then extension=tgz; architecture=64; binary_dir=linux-x64; fi
    mkdir -p "$JETPACK_DOWNLOADS" || fail
    download_archive "$GE_MAKE-$GE_VERSION-$architecture.$extension"
    download_archive "$GE_MAKE-$GE_VERSION-common.$extension"
    if [[ ! -e $SGE_ROOT/inst_sge ]]; then
        tar -xf "$JETPACK_DOWNLOADS/$GE_MAKE-$GE_VERSION-common.$extension" -C "$SGE_ROOT" || fail
    fi
    if [[ ( $GE_MAKE != ge && $GE_MAKE != sge ) || ! -e $SGE_ROOT/bin/$binary_dir ]]; then
        tar -xf "$JETPACK_DOWNLOADS/$GE_MAKE-$GE_VERSION-$architecture.$extension" -C "$SGE_ROOT" || fail
    fi
}

install_qmaster() {
    local filters=''
    if [[ $GE_VERSION == 8* ]]; then filters+='; /^SGE_ENABLE_ST=/d'; fi
    if [[ $GE_VERSION == 8.1* ]]; then filters+='; /^DB_SPOOLING_SERVER=/d'; fi
    sed -e "$filters" \
        -e "s|__SGE_ROOT__|${SGE_ROOT}|g" \
        -e "s|__QMASTER_PORT__|${QMASTER_PORT}|g" \
        -e "s|__EXECD_PORT__|${EXECD_PORT}|g" \
        -e "s|__GE_CLUSTER__|${GE_CLUSTER}|g" \
        -e "s|__SGE_CELL__|${SGE_CELL}|g" \
        -e "s|__ADMIN_USER__|${ADMIN_USER}|g" \
        -e "s|__QMASTER_SPOOL__|${QMASTER_SPOOL}|g" \
        -e "s|__EXECD_SPOOL__|${EXECD_SPOOL}|g" \
        -e "s|__GID_RANGE__|${GID_RANGE}|g" \
        -e "s|__SPOOLING_METHOD__|${SPOOLING_METHOD}|g" \
        -e "s|__NODE_NAME__|${NODE_NAME}|g" \
        -e "s|__IGNORE_FQDN__|${IGNORE_FQDN}|g" \
        -e "s|__ADMIN_MAIL__|${ADMIN_MAIL}|g" \
        -e "s|__SHADOW_HOST__|${SHADOW_HOST}|g" \
        "$TEMPLATES/headnode.conf.template" > "$SGE_ROOT/conf/$NODE_NAME.conf" || fail
    chmod 0644 "$SGE_ROOT/conf/$NODE_NAME.conf" || fail
    if [[ ! -e "$SGE_ROOT/$SGE_CELL" ]]; then
        (
            cd "$SGE_ROOT" || fail
            ./inst_sge -m -auto "$SGE_ROOT/conf/$NODE_NAME.conf" || fail
        )
    fi
    
    # -s creates a symbolic link.
    # -f replaces an existing destination, so reruns don’t fail.
    # -n treats an existing symlink to a directory as the destination to replace, rather than creating a link inside that directory.
    ln -sfn "$SGE_ROOT/$SGE_CELL/common/settings.sh" /etc/profile.d/sgesettings.sh || fail
    ln -sfn "$SGE_ROOT/$SGE_CELL/common/settings.csh" /etc/profile.d/sgesettings.csh || fail
    ln -sfn "$SGE_ROOT/$SGE_CELL/common/settings.sh" /etc/cluster-setup.sh || fail
    ln -sfn "$SGE_ROOT/$SGE_CELL/common/settings.csh" /etc/cluster-setup.csh || fail
    if [[ $PLATFORM_FAMILY == rhel && ${VERSION_ID%%.*} -lt 7 ]]; then
        hostname -s > "$SGE_ROOT/$SGE_CELL/common/act_qmaster" || fail #JELENA: check what this gives and compare to node:hostname
    else
        hostname -f > "$SGE_ROOT/$SGE_CELL/common/act_qmaster" || fail
    fi
}

configure_services() {
    local sge_service sge_service_template sge_service_name sge_service_initfile
    local sge_execd_service sge_qmasterd_service
    local -a sge_services=(sgeexecd sgemasterd) sge_service_names=()
    INIT_SYSTEM=systemd
    if [[ $PLATFORM_FAMILY == rhel && ${VERSION_ID%%.*} -le 6 ]]; then INIT_SYSTEM=sysv; fi
    for sge_service in "${sge_services[@]}"; do
        sge_service_template="$sge_service.service.template"
        sge_service_name="$sge_service.service"
        sge_service_initfile="/etc/systemd/system/$sge_service_name"
        if [[ $INIT_SYSTEM == sysv ]]; then
            sge_service_template="$sge_service.init.template"
            sge_service_name="$sge_service"
            sge_service_initfile="/etc/init.d/$sge_service"
        fi
        sed -e "s|__SGE_ROOT__|${SGE_ROOT}|g" \
            -e "s|__SGE_CELL__|${SGE_CELL}|g" \
            -e "s|__QMASTER_PORT__|${QMASTER_PORT}|g" \
            -e "s|__EXECD_PORT__|${EXECD_PORT}|g" \
            "$TEMPLATES/$sge_service_template" > "$sge_service_initfile" || fail
        chown root:root "$sge_service_initfile" || fail
        chmod 0755 "$sge_service_initfile" || fail
        sge_service_names+=("$sge_service_name")
    done

    sge_execd_service=${sge_service_names[0]}
    sge_qmasterd_service=${sge_service_names[1]}

    if [[ $INIT_SYSTEM == systemd ]]; then #JELENA: when testing check for legacy rhel AND systemctl paths
        systemctl daemon-reload || fail
        systemctl enable "$sge_execd_service" || fail
    else
        chkconfig --add "$sge_execd_service" || fail
        chkconfig "$sge_execd_service" on || fail
    fi
    if ps aux | grep sge_qmaster | grep -v grep | grep qmaster > /dev/null; then
        "$SGE_ROOT/$SGE_CELL/common/sgemaster" stop || fail
    fi
    if [[ $INIT_SYSTEM == systemd ]]; then
        systemctl enable "$sge_qmasterd_service" || fail
        systemctl start "$sge_qmasterd_service" || fail
    else
        chkconfig --add "$sge_qmasterd_service" || fail
        chkconfig "$sge_qmasterd_service" on || fail
        service "$sge_qmasterd_service" start || fail
    fi
}

wait_for_qmaster() {
    local attempt status
    for attempt in {1..10}; do
        if status=$(qconf -sconf 2>&1); then return 0; fi
        printf 'Waiting for qmaster (attempt %s/10).\n' "$attempt" >&2
        sleep 3 || fail
    done
    printf '%s\n' "$status" >&2
    fail "Qmaster did not become ready"
}

clear_old_hosts() {
    local CURRENT_HOST HOSTS HOST HOSTGROUPS HOSTGROUP
    local listing_error_file listing_error listing_status
    [[ ! -e "$STATE_DIR/gridengine.clear.hosts" ]] || return 0
    CURRENT_HOST=$(hostname -s) || fail
    # Allow qconf -sel to report no execution hosts without failing because this is the case for a fresh cluster
    listing_error_file=$(mktemp) || fail
    if HOSTS=$(LC_ALL=C qconf -sel 2>"$listing_error_file"); then
        listing_status=0
    else
        listing_status=$?
    fi
    listing_error=$(cat "$listing_error_file") || {
        rm -f -- "$listing_error_file"
        fail
    }
    rm -f -- "$listing_error_file" || fail
    if [[ -n $listing_error ]]; then printf '%s\n' "$listing_error" >&2; fi
    if [[ $listing_status != 0 ]]; then
        [[ $listing_status == 1 && -z $HOSTS &&
            $listing_error == "no execution host defined" ]] || fail
    fi
    for HOST in $HOSTS; do
        [[ ${HOST%%.*} != "$CURRENT_HOST" ]] || continue
        qmod -d "*@$HOST" || fail
        HOSTGROUPS=$(qconf -shgrpl) || fail
        for HOSTGROUP in $HOSTGROUPS; do
            qconf -dattr hostgroup hostlist "$HOST" "$HOSTGROUP" || fail
        done
        qconf -purge queue slots "all.q@$HOST" || fail
        qconf -de "$HOST" || fail
        qconf -ds "$HOST" || fail
        qconf -dh "$HOST" || fail
        rm -rf -- "$SGE_ROOT/$SGE_CELL/spool/$HOST" || fail
    done
    touch "$STATE_DIR/gridengine.clear.hosts" || fail
}

configure_complexes() {
    local name
    if [[ $GE_MAKE == ge ]]; then
        if version_at_least "$GE_VERSION" 8.5; then
            for name in slot_type onsched placement_group exclusive nodearray; do
                if [[ -d "$SGE_ROOT/conf" ]]; then
                    cp "$ASSETS/conf/complex_$name" "$SGE_ROOT/conf/complex_$name" || fail
                    chown root:root "$SGE_ROOT/conf/complex_$name" || fail
                    chmod 0755 "$SGE_ROOT/conf/complex_$name" || fail
                fi
                if [[ ! -e "$STATE_DIR/gridengine.setcomplex.$name.done" ]]; then
                    qconf -Ace "$SGE_ROOT/conf/complex_$name" || fail
                    touch "$STATE_DIR/gridengine.setcomplex.$name.done" || fail
                fi
            done
        else
            qconf -sc 2>&1 | grep -vE '^slot_type|^onsched|^placement_group|^exclusive|^nodearray' > "$SGE_ROOT/conf/complexes_install" || fail
            cat >> "$SGE_ROOT/conf/complexes_install" <<EOF || fail
nodearray               nodearray     RESTRING    ==      YES         NO         NONE     0       NO
slot_type               slot_type     RESTRING    ==      YES         NO         NONE     0       NO
exclusive               exclusive     BOOL        EXCL    YES         YES        0        1000    NO
placement_group         group         RESTRING    ==      YES         NO         NONE     0       NO
onsched                 os            BOOL        ==      YES         NO         0        0       NO
EOF
            qconf -Mc "$SGE_ROOT/conf/complexes_install" || test 1
            qconf -sc | grep slot_type > /dev/null || fail
            qconf -sc | grep onsched > /dev/null || fail
            qconf -sc | grep placement_group > /dev/null || fail
            qconf -sc | grep exclusive > /dev/null || fail
            qconf -sc | grep nodearray > /dev/null || fail
        fi
    elif [[ $GE_MAKE == sge ]]; then
        cp "$ASSETS/conf/complexes" "$SGE_ROOT/conf/complexes" || fail
        chown root:root "$SGE_ROOT/conf/complexes" || fail
        chmod 0755 "$SGE_ROOT/conf/complexes" || fail
        apply_once gridengine.setcomplexes.done qconf -Mc "$SGE_ROOT/conf/complexes"
    fi
}

write_scheduler_configs() {
    local filters=''
    case "$PLATFORM_FAMILY" in
        rhel) MAIL_ROOT=/bin ;;
        debian) MAIL_ROOT=/usr/bin ;;
        *) fail "Unsupported platform family: $PLATFORM_FAMILY" ;;
    esac
    sed -e "s|__EXECD_SPOOL__|${EXECD_SPOOL}|g" \
        -e "s|__MAIL_ROOT__|${MAIL_ROOT}|g" \
        -e "s|__GID_RANGE__|${GID_RANGE}|g" \
        "$TEMPLATES/global.template" > "$SGE_ROOT/conf/global" || fail
    chown root:root "$SGE_ROOT/conf/global" || fail
    chmod 0755 "$SGE_ROOT/conf/global" || fail
    if [[ $GE_MAKE != ge ]]; then
        filters+='; /^backfilling[[:space:]]/d; /^fair_urgency_list[[:space:]]/d'
    fi
    if [[ $GE_MAKE != ge ]] || ! version_at_least "$GE_VERSION" 8.3.0; then
        filters+='; /^prioritize_preemptees[[:space:]]/,/^preemption_priority_adjustments[[:space:]]/d'
    fi
    if [[ $GE_MAKE != sge ]] && ! version_at_least 8.6.0 "$GE_VERSION"; then
        filters+='; /^load_formula[[:space:]]/d; /^queue_sort_method[[:space:]]/d'
    fi
    if [[ $GE_MAKE != ge ]] || ! version_at_least "$GE_VERSION" 8.6.0; then
        filters+='; /^host_sort_formula[[:space:]]/,/^weight_queue_seqno[[:space:]]/d'
    fi
    sed -e "$filters" "$TEMPLATES/sched.template" > "$SGE_ROOT/conf/sched" || fail
    chown root:root "$SGE_ROOT/conf/sched" || fail
    chmod 0755 "$SGE_ROOT/conf/sched" || fail
}

configure_scheduler() {
    local name current install_file filters=''
    
    clear_old_hosts

    apply_once gridengine.global.set qconf -Mconf "$SGE_ROOT/conf/global"
    apply_once gridengine.sched.set qconf -Msconf "$SGE_ROOT/conf/sched"

    if [[ ! -e $SGE_ROOT/$SGE_CELL/common/sge_qstat ]]; then
        echo "-u *" > "$SGE_ROOT/$SGE_CELL/common/sge_qstat" || fail
    fi

    if [[ ! -e $STATE_DIR/gridengine.sgesched.schedexecinst ]]; then
        if (
            cd "$SGE_ROOT" || fail
            ./inst_sge -x -noremote -auto "$SGE_ROOT/conf/$NODE_NAME.conf"
        ); then
            touch "$STATE_DIR/gridengine.sgesched.schedexecinst" || fail 
        else
            if install_file=$(ls -t /tmp/install.* | grep -E 'install\.[0-9]+' | sed -n '1p') &&
                [[ -e $install_file ]]; then
                echo "Here are the contents of $install_file" >&2
                cat "$install_file" >&2 || fail
            else
                fail "There is no install log file"
            fi
            fail ""
        fi
    fi

    if [[ $GE_MAKE != ge ]] || ! version_at_least "$GE_VERSION" 8.3.0; then
        filters+='; /^license_constraints[[:space:]]/,/^license_oversubscription[[:space:]]/d'
    fi
    sed -e "$filters" \
        -e "s|__NODE_NAME__|${NODE_NAME}|g" \
        -e "s|__SLOT_TYPE__|${SLOT_TYPE}|g" \
        "$TEMPLATES/exec.template" > "$SGE_ROOT/conf/exec" || fail
    chown root:root "$SGE_ROOT/conf/exec" || fail
    chmod 0755 "$SGE_ROOT/conf/exec" || fail 

    sed -e "s|__SGE_ROOT__|${SGE_ROOT}|g" \
        -e "s|__NODE_NAME__|${NODE_NAME}|g" \
        "$TEMPLATES/gridengine.q.template" > "$SGE_ROOT/conf/gridengine.q" || fail
    chown root:root "$SGE_ROOT/conf/gridengine.q" || fail
    chmod 0755 "$SGE_ROOT/conf/gridengine.q" || fail

    mkdir -p "$SGE_ROOT/hooks" || fail 
    cp -r "$ASSETS/hooks/." "$SGE_ROOT/hooks/" || fail
    chown -R root:root "$SGE_ROOT/hooks" || fail
    find "$SGE_ROOT/hooks" -type d -exec chmod 0755 {} + || fail
    find "$SGE_ROOT/hooks" -type f -exec chmod 0644 {} + || fail

    cp "$ASSETS/sbin/SGESuspend.sh" "$ASSETS/sbin/SGETerm.sh" "$SGE_ROOT/" || fail
    chown root:root "$SGE_ROOT/SGESuspend.sh" "$SGE_ROOT/SGETerm.sh" || fail
    chmod 0755 "$SGE_ROOT/SGESuspend.sh" "$SGE_ROOT/SGETerm.sh" || fail

    
    configure_complexes 

    cat > "$SGE_ROOT/conf/pecfg" <<'EOF' || fail
pe_list [@cyclehtc=make,smpslots],[@cyclempi=mpi,mpislots]
hostlist @cyclehtc,@cyclempi
EOF
    chown root:root "$SGE_ROOT/conf/pecfg" || fail
    chmod 0755 "$SGE_ROOT/conf/pecfg" || fail

    filters=''
    if [[ $GE_VERSION != 8.1* ]]; then filters+='; /^qsort_args[[:space:]]/d'; fi
    if [[ $GE_MAKE != ge ]]; then
        filters+='; /^daemon_forks_slaves[[:space:]]/d; /^master_forks_slaves[[:space:]]/d'
    fi
    if [[ $GE_MAKE != ge ]] || ! version_at_least "$GE_VERSION" 8.6.0; then
        filters+='; /^per_pe_task_prolog[[:space:]]/d; /^per_pe_task_epilog[[:space:]]/d'
    fi
    for name in make mpi mpislots smpslots; do
        sed -e "$filters" \
            -e "s|__SGE_ROOT__|${SGE_ROOT}|g" \
            "$TEMPLATES/$name.template" > "$SGE_ROOT/conf/$name" || fail
        chown root:root "$SGE_ROOT/conf/$name" || fail
        chmod 0755 "$SGE_ROOT/conf/$name" || fail
        current=$(qconf -spl) || fail
        if ! grep -q "$name" <<< "$current"; then
            qconf -Ap "$SGE_ROOT/conf/$name" || fail
        fi
    done

    current=$(qconf -shgrpl) || fail
    for name in cyclempi cyclehtc; do
        if ! grep -Fxq "@$name" <<< "$current"; then
            cat > "$SGE_ROOT/conf/$name" <<EOF || fail
group_name @$name
hostlist $NODE_NAME
EOF
            chown root:root "$SGE_ROOT/conf/$name" || fail
            chmod 0644 "$SGE_ROOT/conf/$name" || fail
            qconf -Ahgrp "$SGE_ROOT/conf/$name" || fail
        fi
    done

    # Don't set the parallel environments for the all.q once we've already run this.
    # To test, look for one of the PEs we add in the list of PEs associated with the queue.
    current=$(qconf -sq all.q) || fail
    if [[ $current != *mpislots* ]]; then
        qconf -Rattr queue "$SGE_ROOT/conf/pecfg" all.q || fail
    fi

    
    # Configure the qmaster to not run jobs unless the jobs themselves are configured to run on the qmaster host.
    # It shouldn't be a problem for this to be set every converge.
    qconf -Me "$SGE_ROOT/conf/exec" || fail

    if [[ -f "$SGE_ROOT/SGESuspend.sh" && -f "$SGE_ROOT/SGETerm.sh" && -f "$SGE_ROOT/conf/gridengine.q" && ! -f "$STATE_DIR/gridengine.qcfg" ]]; then
        qconf -Rattr queue "$SGE_ROOT/conf/gridengine.q" all.q || fail
        touch "$STATE_DIR/gridengine.qcfg" || fail
    fi
}

configure_monitoring() {
    if version_at_least "$JETPACK_VERSION" 8.1; then return 0; fi
    local monitoring_config="$JETPACK_HOME/config/service.d/gridengine.json"
    if [[ ! -e $monitoring_config ]]; then
        mkdir -p "$JETPACK_HOME/config/service.d" || fail
        cat > "$monitoring_config" <<EOF || fail
{
  "system": "gridengine",
  "cluster_name": "$CLUSTER_NAME",
  "hostname": "$NODE_NAME",
  "ports": {"ssh": 22},
  "cellname": "$SGE_CELL",
  "gridengineroot": "$SGE_ROOT"
}
EOF
        chown root:root "$monitoring_config" || fail
        chmod 0750 "$monitoring_config" || fail
    fi
    jetpack send -r "$SERVICE_STATUS_ROUTING_KEY.gridengine" -f "$monitoring_config" || fail
}

install_autoscaler() {
    local marker="$BOOTSTRAP/gridenginevenv.installed" username url
    if [[ ! -e $BOOTSTRAP/gridengine/logging.conf ]]; then
        cp "$ASSETS/conf/logging.conf" "$INSTALL_DIR/logging.conf" || fail
        chown root:root "$INSTALL_DIR/logging.conf" || fail
        chmod 0644 "$INSTALL_DIR/logging.conf" || fail
    fi
    if [[ -e $marker ]]; then return 0; fi
    username=$(config cyclecloud.config.username "") || fail
    url=$(config cyclecloud.config.web_server "") || fail
    (
        cd "$BOOTSTRAP" || fail
        rm -f -- "$INSTALLER" || fail
        jetpack download "$INSTALLER" --project gridengine ./ || fail
        tar -xzf "$INSTALLER" || fail
        cd cyclecloud-gridengine || fail
        mkdir -p "$INSTALL_DIR/venv" || fail
        bash ./install.sh --install-python3 --venv "$INSTALL_DIR/venv" || fail
        bash ./generate_autoscale_json.sh   --cluster-name "$CLUSTER_NAME" \
                                            --username "$username" \
                                            --url "$url" \
                                            --relevant-complexes "$RELEVANT_COMPLEXES" \
                                            --idle-timeout "$IDLE_TIMEOUT" || fail
        touch "$marker" || fail
    )
}

configure_namespace
mkdir -p "$BOOTSTRAP/gridengine" "$INSTALL_DIR" "$STATE_DIR" || fail
install_packages 
create_admin 

mkdir -p "$SGE_ROOT" || fail
chown "$ADMIN_UID:$ADMIN_USER_GID" "$SGE_ROOT" || fail
chmod 0755 "$SGE_ROOT" || fail

install_binaries #JELENA iffy about this one still
mkdir -p "$SGE_ROOT/conf" || fail
chown "$ADMIN_UID:$ADMIN_USER_GID" "$SGE_ROOT/conf" || fail
chmod 0755 "$SGE_ROOT/conf" || fail

install_qmaster
write_scheduler_configs
configure_services
. /etc/cluster-setup.sh || fail 
wait_for_qmaster #JELENA: this can probably be corrected idk if i like the prints, but good enough for now
configure_scheduler 
configure_monitoring
install_autoscaler