#!/bin/bash
source "${CYCLECLOUD_PROJECT_PATH}/default/files/utils.sh" || exit 1

ROLE=server

case "$ROLE" in
    server)
        ROLE_SCRIPT="server-install.sh"
        ;;
    *) fail "Unknown gridengine role '$ROLE'" ;;
esac

bash "${CYCLECLOUD_PROJECT_PATH}/default/roles/${ROLE_SCRIPT}" || fail
