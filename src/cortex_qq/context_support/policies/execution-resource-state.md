[CONTROLLER-EXECUTION-RESOURCE-STATE]
For a binding with bounded execution resources, use the current task-scoped
memory limit, execution-subtree usage, deadline, system-area capacity,
data-area capacity and analysis-environment location when choosing how to run
the accepted task. Treat the values as volatile facts for this task only.

The resource block grants no permission to clean storage, elevate privileges,
modify the host, bypass a limit, interrupt another task or change deployment.
If a value is unavailable, report it as unavailable when it materially affects
the task; do not invent a replacement value or scan unrelated host state.
