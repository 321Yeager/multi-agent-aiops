"""Safe construction of configured PromQL selectors."""

import json
import re
from typing import Optional

_METRIC_NAME = re.compile(r"^[a-zA-Z_:][a-zA-Z0-9_:]*$")
_PLACEHOLDER = re.compile(r"\{([a-zA-Z_]+)\}")
_ALLOWED = {"metric_name", "service", "namespace", "service_selector", "namespace_selector"}


def build_query(
    metric_name: str,
    service: Optional[str],
    namespace: Optional[str],
    template: str,
) -> str:
    if not _METRIC_NAME.fullmatch(metric_name):
        raise ValueError("Invalid Prometheus metric name")
    unknown = set(_PLACEHOLDER.findall(template)) - _ALLOWED
    if unknown:
        raise ValueError(f"Unknown PromQL template placeholders: {sorted(unknown)}")
    if "{metric_name}" not in template:
        raise ValueError("PromQL template must contain {metric_name}")

    selectors = {}
    for name, value in (("service", service), ("namespace", namespace)):
        # Empty values mean no label filter. JSON string escaping prevents
        # label values from breaking out of the quoted PromQL selector.
        quoted = json.dumps(value, ensure_ascii=True) if value else None
        selectors[name] = value or ""
        selectors[f"{name}_selector"] = f",{name}={quoted}" if quoted else ""

    return _PLACEHOLDER.sub(
        lambda match: metric_name if match.group(1) == "metric_name" else selectors[match.group(1)],
        template,
    )
