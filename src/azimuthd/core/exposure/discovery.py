"""Transport-independent task discovery. No implicit full-host URL or tool."""

from .profile import ExposureProfile

DELEGATE_QUERY = 'GET /v1/delegate?platform=<platform>&channel=<channel>'
DELEGATE_GUIDE = ('For a known target, use ' + DELEGATE_QUERY +
                  ' to find authorized operations, parameters, examples and errors.')
DELEGATE_ERRORS = {
    401: 'A current task credential is required.',
    403: 'Task, target scope or operation is not authorized.',
    404: 'The authorized target route is unavailable.',
    409: 'The document version advanced; read again before retrying.',
    410: 'The task credential is no longer active.',
    422: 'Invalid parameters or the operation does not apply to the target.',
    501: 'The operation is not registered or the target has not enabled it.',
    503: 'The live policy document is unavailable.',
}

GUIDANCE = {
    "self_chat": 'Current conversation: send with mode:"display", no target; check GET /v1/status/{delivery_id}.',
    "self_schedule": "Discover event operations for this conversation.",
    "c2c_send": 'Use send with mode:"c2c" for authorized targets; check status before retry.',
    "assets": "Read shared assets via authorized handles.",
    "context_ctl": "Inspect or rebuild current context.",
    "wakeups": "Manage watches and event subscriptions.",
    "memory": "Inspect or adjust session memory.",
    "cross_field_manage": DELEGATE_GUIDE,
    "host_ops": "Host operations.",
    "service_admin": "Service administration.",
}


def route_disclosure(*alternatives, cross_field=(), unbound=()):
    """Declare the handler's existing capabilities for discovery, not admission.

    Actions within one alternative are required together; alternatives cover
    single routes that support different operations depending on the payload.
    Use cross_field for an explicit destination other than the current field,
    or unbound when the handler checks the grant independent of a destination.
    """
    def annotate(endpoint):
        endpoint.task_route_disclosure = (alternatives, cross_field, unbound)
        return endpoint
    return annotate


def projected_routes(app, grant, field):
    """Intersect mounted route inventory with the current field's signed grant."""
    disclosures = getattr(app.state, 'route_disclosures', {})

    def permits(alternatives, target):
        return any(all(grant.allows(action, target) for action in actions) for actions in alternatives)

    def visible(route):
        if grant.managed_origin and not (
            route in {'POST /v1/operation', 'POST /v1/transfer-input', 'GET /v1/media',
                      'GET /v1/grant', 'GET /v1/help', 'GET /v1/docs'}
            or route.startswith('POST /v1/assets/')
        ):
            return False
        rule = disclosures.get(route)
        if rule is None:
            return True
        local, cross_field, unbound = rule
        return (permits(local, field) or permits(unbound, None)
                or bool(cross_field) and any(permits(cross_field, target)
                                            for target in grant.target_fields if target != field))

    return {
        group: [route for route in routes if visible(route)]
        for group, routes in app.state.surface_routes.items()
    }


def target_operations(store, table, grant, target, specs):
    from azimuthd.core.authority.field_operations import (
        InvalidOperation, authorize_operation, declared_at_target, operation_route,
    )

    target_route = None
    for name, spec in specs.items():
        try:
            authorize_operation(grant, target, name, spec.readonly)
            if target_route is None:
                target_route = operation_route(table, target, None, None)
            if not declared_at_target(spec, target_route):
                continue
            if spec.target_check:
                spec.target_check(store, target, target_route)
        except (PermissionError, InvalidOperation):
            continue
        yield spec


def governance_catalog(store, table, ctx, *, include_targets=False, target=None):
    from azimuthd.core.authority.field_operations import (
        OperationTargetUnavailable, authorize_operation, governance_subject, operation_route,
        registered_operations,
    )
    from azimuthd.core.authority.field_policy import runtime_policy
    from azimuthd.core.policy.routes.route_view import configured_field_access
    from azimuthd.core.edge.ports.contracts import Target
    from azimuthd.core.policy.routes.route_view import route_key

    if target is not None:
        admitted = governance_subject(store, ctx, table, refresh=False)
        authorize_operation(admitted, target, None, True)
        operation_route(table, target, None, None)
    try:
        grant = governance_subject(store, ctx, table)
    except PermissionError:
        if target is not None:
            raise
        # The task lease may still be valid for ordinary help after live
        # field governance was revoked. Omit the governance catalog only.
        return [], {}
    policy = runtime_policy(store, routes=table)
    specs = registered_operations(store)
    def offered(destination):
        return target_operations(store, table, grant, destination, specs)
    if target is not None:
        authorize_operation(grant, target, None, True)
        return {'operations': {spec.name: operation_detail(spec, target) for spec in offered(target)},
                'errors': DELEGATE_ERRORS}

    names, by_field = set(), {}
    for platform, channel, route in table.effective_targets() if table is not None else ():
        if channel == '*':
            continue
        destination = Target(platform, channel)
        try:
            available = {spec.name for spec in offered(destination)}
        except OperationTargetUnavailable:
            continue
        names.update(available)
        # Names alone are safe on direct help; automatic shared discovery
        # never lists private routes. An explicit query doesn't enumerate them.
        if include_targets and available and configured_field_access(route) != 'private':
            physical = route_key(destination)
            alias = policy.field_key(physical)
            field = alias if alias.startswith('field:') else physical
            by_field.setdefault(field, set()).update(available)
    return sorted(names), {field: sorted(items) for field, items in sorted(by_field.items())}


def operation_detail(spec, target):
    return {'method': 'POST', 'path': '/v1/delegate/' + spec.name, 'readonly': spec.readonly,
            'arguments': spec.arguments or 'Operation arguments are defined by the registered handler.',
            'example': {**(spec.example or {}), 'target': {'platform': target.platform, 'channel': target.channel}}}


def governance_summary(names):
    return {'management_operation_names': names, 'management_query': DELEGATE_QUERY}


def governance_text(data):
    names = data.get('management_operation_names')
    return [DELEGATE_GUIDE, 'Governance operations: ' + ', '.join(names)] if names else []


def catalog(profile: ExposureProfile, *, visible_fields=None, management_fields=None, routes=None,
            management_operations=None, management_operation_names=None, target_names=None):
    fields = profile.visible_targets(visible_fields)
    surfaces = sorted(
        group
        for group in profile.api_surfaces
        if (routes is None or routes.get(group))
        and (group != "c2c_send" or fields is None or fields)
        and (group != "cross_field_manage" or management_fields is None or management_fields
             or management_operation_names)
    )
    result = {
        "surfaces": surfaces,
        "plugins": sorted(profile.plugins),
        "services": sorted(profile.service_mounts),
    }
    if "c2c_send" in surfaces and fields is not None:
        names = fields if target_names is None else set(fields) & set(target_names)
        if names:
            result["targets"] = sorted(names)
    if "cross_field_manage" in surfaces:
        if management_fields is not None:
            result["management_targets"] = sorted(management_fields)
        if management_operations is not None:
            result["management_operations"] = management_operations
        if management_operation_names:
            result.update(governance_summary(management_operation_names))
    if routes is not None:
        result["routes"] = sorted({
            path for group in (*surfaces, "discovery", "grant") for path in routes.get(group, ())
        })
    return result


def _guidance(data):
    lines = []
    for group in data["surfaces"]:
        if group == "self_chat" and "routes" in data and not {
            "POST /v1/send", "GET /v1/status/{delivery_id}"
        }.issubset(data["routes"]):
            lines.append("Current conversation.")
        else:
            if group != "cross_field_manage" or not data.get("management_operation_names"):
                lines.append(GUIDANCE[group])
    for key in ("targets", "management_targets", "plugins", "services"):
        if data.get(key):
            lines.append(key + ": " + ", ".join(data[key]))
    for field, operations in data.get("management_operations", {}).items():
        lines.append(field + ": " + ", ".join(operations))
    lines.extend(governance_text(data))
    lines.extend(data.get("authority", {}).values())
    return lines


def describe(data):
    return "\n".join(_guidance(data) + data.get("routes", []))


_CATALOG = '{"operation":"catalog","payload":{}}'
_OPERATION = "POST /v1/operation"
_EXEC = 'cortex_task.workspace_exec(argv=["python3", "-c", "print(42)"])'


def docs(data):
    """Annotate mounted routes only, including the assets operation template."""
    lines = _guidance(data)
    routes = data["routes"]
    surfaces = data["surfaces"]
    examples = {}
    if "self_chat" in surfaces:
        examples.update({
            "POST /v1/send": (
                ' {"request_key":"unique-key","mode":"display","parts":['
                '{"kind":"image","path":".qq-derived/out.png"},{"kind":"text","text":"Done"}]}'
                '\n  Omit target for this conversation. Use kind "file" for documents. '
                'Use workspace-relative paths (no ..), absolute workspace paths or original '
                'current-session generated image paths.'
            ),
            "GET /v1/status/{delivery_id}": "?version=1&wait=20",
            _OPERATION: ' {"operation":"<name>","payload":{}}; first discover operations with ' + _CATALOG,
            "GET /v1/media": "?reference=<msg_id>:<index>",
            "GET /v1/history": "?limit=15&view=compact",
        })
    if "assets" in surfaces:
        template = "POST /v1/assets/{operation}"
        for name, body in (("search", '{"query":"..."}'), ("inspect", '{"handle":"asset://..."}')):
            route = template.format(operation=name)
            examples[route] = " " + body
            if template in routes:
                examples[template] = examples.get(template, "") + "\n  " + route + " " + body
        if "self_chat" in surfaces and any(r.startswith("POST /v1/assets/") for r in routes):
            examples["POST /v1/send"] += " Authorized asset:// handles are also supported."
    if "c2c_send" in surfaces:
        examples["GET /v1/targets"] = "?query=<name>"
    if "self_schedule" in surfaces:
        examples["GET /v1/events/tree"] = "?root_run_id=<run_id>"
    if "GET /v1/context/status" in routes:
        examples["GET /v1/context/status"] = " (omit session_id for this session)"
    if "wakeups" in surfaces:
        examples["GET /v1/wakeups"] = "?active_only=true&limit=100"
    if "memory" in surfaces:
        examples["GET /v1/resources"] = " (current session)"
    if "cross_field_manage" in surfaces:
        examples["GET /v1/delegate"] = "?platform=<platform>&channel=<channel>"
        examples["POST /v1/delegate/{operation}"] = ' {"target":{"platform":"...","channel":"..."}}'
    if "host_ops" in surfaces:
        examples["GET /v1/activity/snapshot"] = " (no body)"
    if "service_admin" in surfaces:
        examples["GET /v1/service/deliveries"] = "?request_key=<key>"
    return "\n".join(lines + [route + examples.get(route, "") for route in routes])


def prompt_block(profile, admission, variant, visible_fields=None, routes=None, management_fields=None):
    from azimuthd.core.cognition.projection.prompts import PromptBlock, _text_version

    url = admission["api_base_url"]
    data = catalog(profile, visible_fields=visible_fields, management_fields=management_fields, routes=routes,
                   management_operations=admission.get("management_operations"))
    base = f"[Cortex task API]\nBase URL: {url}\n"
    guide = describe(data) + "\nSee GET /v1/docs."
    text = base + guide
    native = "[Cortex task API]\n" + guide
    if profile.egress_mode == "netns_socket_proxy":
        python = "python3 (Pillow, NumPy, Matplotlib)" if admission.get("workspace_python") else "python3"
        native += (f"\nNative terminal commands are disabled for AGY. Use {_EXEC} for all shell commands, "
                   f"scripts, {python}, ffmpeg, rg and public web access via the filtered proxy.")
        if "self_chat" in data["surfaces"] and "POST /v1/send" in data.get("routes", ()):
            native += ("\nSend current-session generated images by original path or read them from read-only "
                       ".session-generated/ in workspace_exec and save edits in .qq-derived/; "
                       "POST /v1/send accepts workspace-relative paths.")
    else:
        native += f"\nUse {_EXEC} (argv array) for commands requiring the workspace tool sandbox."
    shell = text + "\nUse azimuth-task docs for request shapes; azimuthctl send for published delivery." + "\nX-Azimuth-Task: " + admission["task_token"]
    variants = {
        "shell": shell,
        "native-tools": native,
        "continuation:shell": shell,
        "continuation:native-tools": native,
    }
    return PromptBlock(
        id="task_api",
        role="user",
        source=__name__,
        text=variants[variant],
        variant=variant,
        variants=variants,
        metadata={"receipt_versions": {k: _text_version(text) for k in variants}},
    )


def scoped_mcp(
    tools, profile, *, commands, tool_groups=None, visible_fields=None, routes=None, management_fields=None
):
    """Build the real stdio dispatch table, not a filtered tools/list facade.

    commands maps effective command/alias to canonical manifest name. tools
    must be bound to the scoped task origin and scoped service ingress.
    """
    from azimuthd.core.edge.http.task_mcp import server
    mcp = server(tools)
    data = catalog(profile, visible_fields=visible_fields, routes=routes, management_fields=management_fields)
    keep = {"request", "help", "plugin", "published_service", "workspace_exec"}
    for name, group in (tool_groups or {}).items():
        if group in data["surfaces"]:
            keep.add(name)
    if "self_chat" in data["surfaces"]:
        keep.update(("view_image", "input_images"))
    request = ("Prefer a JSON object as body. A string encoding one JSON object is also accepted. "
               "HTTP errors are tool results: inspect them and continue the task. "
               "See GET /v1/docs for examples.")
    if "self_chat" in data["surfaces"] and _OPERATION in data.get("routes", ()):
        request += f" Discover operations with {_OPERATION} and body {_CATALOG}."
    mcp.tools["request"][1]["description"] = request + "\n" + describe(data)
    mcp.tools = {k: v for k, v in mcp.tools.items() if k in keep}
    return mcp
