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

bash "${CYCLECLOUD_PROJECT_PATH}/default/roles/${ROLE_SCRIPT}" || fail
