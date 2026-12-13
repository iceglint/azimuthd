"""Saved Slack wire/source vocabulary for the shared read-only importer."""
class Source:
    def reconstruct_parts(self,layout):
        from cortex_slack.rendering.renderer import reconstruct_parts
        return reconstruct_parts(layout)
    def render_payload(self,text,part):
        from cortex_slack.rendering.renderer import payload
        return payload(text,part,bound_fallback_text=False)
    def parse(self,text):
        from cortex_slack.commands import parse
        return parse(text)
