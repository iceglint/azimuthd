"""Read command identities from the projected tool catalog."""

def command_names(catalog):
    """Derive allowed command and alias identities from the projected cards."""
    return {
        form["invocation"].split()[0]: name
        for name, entry in catalog.items()
        for form in entry["commands"]
    }
