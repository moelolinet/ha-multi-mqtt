"""Fallbacks for the names voluptuous exposes only through submodules.

``voluptuous.UNSET`` and ``voluptuous.humanize_error`` are re-exported at the
top level by some releases of the library and not by others; the marker for
"no default given" is ``Ellipsis`` in every release that lacks the name.  The
two lookups below settle the difference once so the rest of the integration
imports through :mod:`voluptuous` alone.
"""

from __future__ import annotations

from typing import Any

import voluptuous as vol
from voluptuous.humanize import humanize_error as _humanize_error
from voluptuous.schema_builder import UNDEFINED

#: The sentinel of a marker that carries no default.  ``Optional.default`` is
#: ``voluptuous.schema_builder.UNDEFINED`` -- spelled ``Ellipsis`` in
#: older releases -- when the schema author gave none, which is what ``UNSET`` names.
UNSET: Any = getattr(vol, "UNSET", UNDEFINED)

#: ``voluptuous.humanize.humanize_error``, spelled through the root namespace.
humanize_error = _humanize_error
