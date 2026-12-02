"""Operator console HTTP adapter — JSON API + static React build.

Serves the UiContractService over stdlib HTTP. No auth (spec: flow-ui) —
bind locally or put behind your own gateway, exactly like `keelflow
admin`. The React build in `static/` is optional: the API works without
it, and missing assets degrade to a plaintext hint instead of an error.
"""
