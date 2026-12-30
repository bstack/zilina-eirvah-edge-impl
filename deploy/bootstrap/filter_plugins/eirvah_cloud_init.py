"""Narrow acceptance policy for completed cloud-init on owned bootstrap hosts."""

IMDS_WARNING = (
    "Polling IMDS failed attempt 1 with exception: "
    "UrlError('404 Client Error: Not Found for url: "
    "http://169.254.169.254/metadata/reprovisiondata?api-version=2019-06-01')"
)
STAGES = ("init-local", "init", "modules-config", "modules-final")


def acceptable(status, returncode):
    if isinstance(returncode, bool) or not isinstance(returncode, int) or returncode not in (0, 2):
        return False
    if not isinstance(status, dict) or status.get("status") != "done":
        return False
    warnings = []
    for section in [status, *(status[name] for name in STAGES if name in status)]:
        if not isinstance(section, dict) or section.get("errors") != []:
            return False
        recoverable = section.get("recoverable_errors", {})
        if not isinstance(recoverable, dict) or set(recoverable) - {"WARNING"}:
            return False
        messages = recoverable.get("WARNING", [])
        if not isinstance(messages, list) or any(row != IMDS_WARNING for row in messages):
            return False
        warnings.extend(messages)
    if warnings and str(status.get("datasource", "")).lower() != "azure":
        return False
    # Exit 2 without the known warning is an unexplained degradation, not success.
    return returncode == 0 or bool(warnings)


class FilterModule:
    def filters(self):
        return {"eirvah_cloud_init_acceptable": acceptable}
