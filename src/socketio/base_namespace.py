class BaseNamespace:
    def __init__(self, namespace=None):
        self.namespace = namespace or '/'



class BaseServerNamespace(BaseNamespace):
    def __init__(self, namespace=None):
        super().__init__(namespace=namespace)
        self.server = None


    def rooms(self, sid, namespace=None):
        """Return the rooms a client is in.

        The only difference with the :func:`socketio.Server.rooms` method is
        that when the ``namespace`` argument is not given the namespace
        associated with the class is used.
        """
        pass


class BaseClientNamespace(BaseNamespace):
    def __init__(self, namespace=None):
        super().__init__(namespace=namespace)
        self.client = None

