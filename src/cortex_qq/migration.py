"""Original QQ media vocabulary for the shared read-only importer."""
class Source:
    def media_references(self,inbound):
        from cortex_qq.protocol.attachments import history_media_references
        return history_media_references(inbound)
