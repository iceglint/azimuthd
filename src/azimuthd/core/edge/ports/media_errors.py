"""Typed file and outbound transport refusal results."""


class FileError(Exception):
    def __init__(self, code, status=400):
        self.code, self.status = code, status
        super().__init__(code)


class PlatformRejected(FileError):
    """The platform returned a definite refusal, not a lost write response."""
