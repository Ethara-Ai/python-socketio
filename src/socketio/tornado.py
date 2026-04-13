try:
    from engineio.async_drivers.tornado import get_tornado_handler as \
        get_engineio_handler
except ImportError:  # pragma: no cover
    get_engineio_handler = None


