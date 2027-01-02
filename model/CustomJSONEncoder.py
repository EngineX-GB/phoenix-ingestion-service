import json

class CustomJSONEncoder(json.JSONEncoder):

    def default(self, obj):

        # Handle UserNode and LinksModel objects
        if hasattr(obj, "__dict__"):
            return obj.__dict__

        # Handle sets
        if isinstance(obj, set):
            return list(obj)

        # Handle tuples
        if isinstance(obj, tuple):
            return list(obj)

        return super().default(obj)