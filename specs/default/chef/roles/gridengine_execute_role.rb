name "sge_execute_role"
description "SGE Client Role"
run_list("recipe[cyclecloud::_hosts]", #this is an empty file
  "recipe[cshared::client]", #configures legacy mounting
  "recipe[cuser]", #done by jetpack
  "recipe[gridengine::execute]") #done
