"""Dissect record functions for each operating system."""

import re
from dataclasses import dataclass
from pathlib import Path

PARSERS = {
    "windows": [
        {"name": "evt", "pinned_columns": ("EventID", "Provider_Name", "Channel")},
        {"name": "evtx", "pinned_columns": ("EventID", "Provider_Name", "Channel")},
        {"name": "scraped_evt", "pinned_columns": ("EventID", "Provider_Name", "Channel")},
        "tasks",
        "runkeys",
        "services",
        "cim",
        "regf",
        "sam",
        "applications",
        "clsid",
        "recyclebin",
        "amcache.application_files",
        "amcache.applaunches",
        "amcache.device_containers",
        "amcache.drivers",
        "amcache.files",
        "amcache.general",
        "amcache.shortcuts",
        "shimcache",
        "shellbags",
        "userassist",
        "bam",
        "prefetch",
        "lnk",
        "jumplist.automatic_destination",
        "jumplist.custom_destination",
        "powershell_history",
        "ual.client_access",
        "ual.domains_seen",
        "ual.role_access",
        "ual.system_identities",
        "ual.virtual_machines",
        "defender.exclusions",
        "defender.mpcmdrun",
        "defender.mplog",
        "mru.acmru",
        "mru.lastvisited",
        "mru.msoffice",
        "mru.mstsc",
        "mru.networkdrive",
        "mru.opensave",
        "mru.recentdocs",
        "mru.run",
        "firewall.rules",
        "firewall.logs",
        "browser.downloads",
        "browser.history",
        "browser.extensions",
        "browser.cookies",
        "browser.passwords",
        "webserver.access",
        "webserver.error",
        "webserver.hosts",
        "sru.application",
        "sru.application_timeline",
        "sru.energy_estimator",
        "sru.energy_usage",
        "sru.energy_usage_lt",
        "sru.network_connectivity",
        "sru.network_data",
        "sru.push_notification",
        "sru.sdp_cpu_provider",
        "sru.sdp_network_provider",
        "sru.sdp_physical_disk_provider",
        "sru.sdp_volume_provider",
        "sru.vfu",
        "ssh.authorized_keys",
        "ssh.known_hosts",
        "opensshd.config",
        "putty.known_hosts",
        "putty.sessions",
        "openvpn.config",
        "wireguard.config",
        "vmware.clipboard",
        "vmware.config",
        "vmware.draganddrop",
    ],
    "linux": [
        "wtmp",
        "btmp",
        "utmp",
        "messages",
        "syslog",
        "lastlog",
        "journal",
        "securelog",
        "authlog",
        "audit",
        "atop",
        "packagemanager.logs",
        "services",
        "cronjobs",
        "iptables",
        "bashhistory",
        "wget",
        "vmware.clipboard",
        "vmware.config",
        "vmware.draganddrop",
        "browser.downloads",
        "browser.history",
        "browser.extensions",
        "browser.cookies",
        "browser.passwords",
        "webserver.access",
        "webserver.error",
        "webserver.hosts",
        "ssh.authorized_keys",
        "ssh.known_hosts",
        "opensshd.config",
        "putty.known_hosts",
        "putty.sessions",
        "openvpn.config",
        "wireguard.config",
        "passwords",
        "environ",
    ],
}

EXCLUDE_KEYS = (
    "hostname", "domain", "_source", "_classification", "_generated", "_version",
    "_type", "_recorddescriptor",
)


@dataclass(frozen=True)
class Parser:
    name: str
    output: Path
    pinned_columns: tuple[str, ...] = ()

    @property
    def table_name(self) -> str:
        return self.name.replace(".", "_")


def make_parser(evidence: Path, name: str, pinned_columns=()) -> Parser:
    if not isinstance(name, str) or re.fullmatch(r"[A-Za-z0-9_][A-Za-z0-9_.-]*", name) is None:
        raise ValueError(f"Invalid Dissect function name {name!r}")
    return Parser(name, evidence / "lake" / f"{name}.jsonl", tuple(pinned_columns or ()))


def get_parsers(
        evidence: Path, os_name: str, require_profile: bool = True,
) -> list[Parser]:
    if require_profile and os_name not in PARSERS:
        raise ValueError(f"PARSERS has no profile for OS {os_name!r}")

    entries = PARSERS.get(os_name, [])
    parsers = []
    tables = set()
    for entry in entries:
        if isinstance(entry, str):
            parser = make_parser(evidence, entry)
        elif isinstance(entry, dict):
            parser = make_parser(evidence, entry.get("name"), entry.get("pinned_columns"))
        key = parser.table_name.casefold()
        if key in tables:
            raise ValueError(f"Multiple functions in the OS profile write DuckDB table {parser.table_name!r}")
        tables.add(key)
        parsers.append(parser)
    return parsers
