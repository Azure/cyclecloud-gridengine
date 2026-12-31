#!/bin/bash
umask 0022

source "${CYCLECLOUD_PROJECT_PATH}/default/files/utils.sh" || exit 1

ROLE=$(jetpack config gridengine.role "") || fail
case "$ROLE" in
    execute) ;;
    scheduler) exit 0 ;;
    *) fail "Unknown gridengine role '$ROLE'" ;;
esac

# Start execd only after Jetpack has run the user's cluster-init scripts.
if [[ ! -e /etc/gridengineexecd.installed ]]; then
    source "${CYCLECLOUD_PROJECT_PATH}/default/files/defaults.sh" || fail
    COMPNODE_CONFIG="$JETPACK_HOME/system/chef/cache/compnode.conf"
    EXECUTE_HOSTNAME=$(jetpack props get vm.hostname) || fail

    (
        set -x
        if [ ! -e /etc/profile.d/sgesettings.sh ]; then
            echo Waiting for scheduler
            exit 1
        fi
        source /etc/profile.d/sgesettings.sh
        which qconf > /dev/null || exit 1
        qconf -se "$EXECUTE_HOSTNAME" > /dev/null
        if [ $? != 0 ]; then
            echo "$EXECUTE_HOSTNAME is not authorized to join the cluster yet."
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

    systemctl enable sgeexecd.service || fail
fi
