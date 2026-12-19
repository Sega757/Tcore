"""Test-only namespace bridge; upstream domain package remains authoritative."""
from pkgutil import extend_path
__path__ = extend_path(__path__, __name__)
