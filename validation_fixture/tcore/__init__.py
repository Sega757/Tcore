"""Namespace bridge for isolated hardening tests; never copy into the upstream repo."""
from pkgutil import extend_path
__path__ = extend_path(__path__, __name__)
