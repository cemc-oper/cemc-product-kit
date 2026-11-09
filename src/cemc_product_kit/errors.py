"""Public reki error payloads that survive product worker serialization."""

from reki import QueryError, SourceError


class ProductQueryError(QueryError):
    def __reduce__(self):
        return type(self), (self.code, self.path, self.message, self.to_dict()["context"])


class ProductSourceError(SourceError):
    def __reduce__(self):
        return type(self), (self.code, self.path, self.message, self.to_dict()["context"])
