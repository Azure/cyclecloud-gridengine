#!/bin/bash

JETPACK_PYTHON="${CYCLECLOUD_HOME}/system/embedded/bin/python"
JETPACK_HOME=$(jetpack config cyclecloud.home /opt/cycle/jetpack) || fail
JETPACK_DOWNLOADS=$(jetpack config jetpack.downloads "$JETPACK_HOME/system/chef/cache/jetpack/downloads") || fail

GE_MAKE=$(jetpack config gridengine.make sge) || fail
GE_VERSION=$(jetpack config gridengine.version 2011.11) || fail
SGE_ROOT=$(jetpack config gridengine.root /sched/sge/sge-2011.11) || fail
SGE_CELL=$(jetpack config gridengine.cell default) || fail
PACKAGE_EXTENSION=$(jetpack config gridengine.package_extension tar.gz) || fail
EXTERNAL_DOWNLOAD=$(jetpack config gridengine.use_external_download false) || fail
REMOTE_PREFIX=$(jetpack config gridengine.remote_prefix "") || fail

QMASTER_PORT=$(jetpack config gridengine.sge_qmaster_port 537) || fail
EXECD_PORT=$(jetpack config gridengine.sge_execd_port 538) || fail
GE_CLUSTER=$(jetpack config gridengine.sge_cluster_name grid1) || fail
GID_RANGE=$(jetpack config gridengine.gid_range 20000-20100) || fail
QMASTER_SPOOL=$(jetpack config gridengine.qmaster_spool_dir "$SGE_ROOT/$SGE_CELL/spool/qmaster") || fail
EXECD_SPOOL=$(jetpack config gridengine.execd_spool_dir "$SGE_ROOT/$SGE_CELL/spool") || fail
SPOOLING_METHOD=$(jetpack config gridengine.spooling_method berkeleydb) || fail

SHADOW_HOST=$(jetpack config gridengine.shadow_host "") || fail
ADMIN_MAIL=$(jetpack config gridengine.admin_mail "") || fail

ADMIN_GROUP=$(jetpack config gridengine.group.name sgeadmin) || fail
ADMIN_GID=$(jetpack config gridengine.group.gid 536) || fail
ADMIN_USER=$(jetpack config gridengine.user.name sgeadmin) || fail
ADMIN_DESCRIPTION=$(jetpack config gridengine.user.description "SGE admin user") || fail
ADMIN_HOME=$(jetpack config gridengine.user.home /shared/home/sgeadmin) || fail
ADMIN_SHELL=$(jetpack config gridengine.user.shell /bin/bash) || fail
ADMIN_UID=$(jetpack config gridengine.user.uid 536) || fail
ADMIN_USER_GID=$(jetpack config gridengine.user.gid "$ADMIN_GID") || fail
