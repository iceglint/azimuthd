"""QQ route declarations shared by the independent gateway and business host."""

DEFAULT_PUBLIC_REPLY_WINDOW = 300
AZ_LIKE_PUBLIC_REPLY_WINDOW = 900


def declared_access(route, binding):
    access = route.get('access')
    if access is None:
        access = ('public' if route.get('preset') or route.get('scope') == 'public'
                  else binding.get('access', route.get('scope')))
    return access


def declared_reply_window(route, binding, *, az_like):
    key = 'qq_public_reply_reuse_seconds'
    if az_like and 'reply_reuse_seconds' in route:
        return route['reply_reuse_seconds']
    if key in route:
        return route[key]
    return binding.get(key, AZ_LIKE_PUBLIC_REPLY_WINDOW if az_like else None)
