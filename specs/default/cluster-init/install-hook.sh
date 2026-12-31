#!/bin/bash
source "${CYCLECLOUD_PROJECT_PATH}/default/files/utils.sh" || exit 1

ROLE=$(jetpack config gridengine.role "") || fail

case "$ROLE" in
    scheduler)
        ROLE_SCRIPT="scheduler-install.sh"
        ;;
    execute)
        ROLE_SCRIPT="execute-install.sh"
        ;;
    *) fail "Unknown gridengine role '$ROLE'" ;;
esac

PLATFORM_FAMILY=$(jetpack config platform_family "") || fail
case "$PLATFORM_FAMILY" in
    rhel)
        yum -q install -y binutils || fail
        yum -q install -y hwloc || fail
        if [[ $ROLE == scheduler ]]; then
            yum -q install -y epel-release || fail
            yum -q install -y jemalloc || fail
        fi
        ;;
    *) fail "Unsupported platform family: $PLATFORM_FAMILY" ;;
esac

bash "${CYCLECLOUD_PROJECT_PATH}/default/roles/${ROLE_SCRIPT}" || fail
