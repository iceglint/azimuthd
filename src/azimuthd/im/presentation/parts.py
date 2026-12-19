"""Shared IM interpretation of rendered image parts."""
def is_markdown_image_part(part) -> bool:
    """Return whether an image is a rendered Markdown card rather than a source image."""
    if part.kind != 'image':
        return False
    if part.source.endswith(':md_img'):
        return True
    options = part_options(part)
    if options.get('md_img'):
        return True
    from azimuthd.core.edge.ports.platform_registry import adapters
    return any(adapter.is_markdown_image and adapter.is_markdown_image(part)
               for adapter in adapters(discover=True))


def part_options(part):
    """Decode presentation flags encoded by an adapter in the Part source."""
    from azimuthd.core.edge.ports.platform_registry import activate
    adapter = activate(part.source.partition(':')[0]) if ':' in part.source else None
    if adapter is None:
        return {}
    parser = adapter.part_options.get(part.source.partition(':')[0])
    return parser(part) if parser else {}
