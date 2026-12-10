name "sge_scheduler_role"
description "SGE Scheduler Role"
run_list("role[scheduler]",
  "recipe[cshared::directories]", # already done by jetpack
  "recipe[cuser]",  #already done by jetpack
  "recipe[cshared::server]",
  "recipe[gridengine::scheduler]") # enable chef flag is false so server-install.sh is run instead

default_attributes "cyclecloud" => { "discoverable" => true } # done added to template
