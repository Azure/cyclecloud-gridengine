#
# Cookbook Name:: gridengine
# Recipe:: sge_root
#

sched_mount = (node[:cyclecloud][:mounts] || {})[:nfs_sched] || {}
external_sched_disabled = sched_mount[:disabled].to_s.downcase == "true"
if node[:gridengine][:use_builtin_sched].to_s.downcase == "false" && !external_sched_disabled
  require "digest/sha2"

  cluster_name = node[:cyclecloud][:cluster][:name].to_s
  if cluster_name.empty?
    raise "CycleCloud cluster name is missing; cannot determine the external /sched namespace"
  end

  safe_cluster_name = cluster_name.gsub(/[^a-zA-Z0-9-]/, "-").downcase[0, 80]
  cluster_name_digest = Digest::SHA256.hexdigest(cluster_name)
  node.default[:gridengine][:root] = "/sched/#{safe_cluster_name}-#{cluster_name_digest}/sge/sge-2011.11"

  gridengineroot = node[:gridengine][:root]
  gridenginecell = node[:gridengine][:cell]
  node.default[:gridengine][:qmaster_spool_dir] = "#{gridengineroot}/#{gridenginecell}/spool/qmaster"
  node.default[:gridengine][:execd_spool_dir] = "#{gridengineroot}/#{gridenginecell}/spool"
end
