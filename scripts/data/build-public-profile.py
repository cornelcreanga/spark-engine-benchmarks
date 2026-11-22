#!/usr/bin/env python3
"""Builds the public calibration profile from LANL 2015 and DARPA OpTC aggregate statistics.

Usage:
  scripts/data/build-public-profile.py LANL_WORK_DIR OPTC_WORK_DIR OUT.json

Inputs are the outputs of scripts/data/lanl/build-public-stats.sh (lanl-stats.json, lanl-auth-stats.json)
and scripts/data/optc/build-public-stats.sh (optc-stats.json). Both datasets are public domain (LANL CC0, DARPA OpTC).
The profile uses only these public sources; no internal telemetry informs any value. Every value
is tagged in "provenance" as measured (from the data), derived (computed from measured values),
or assumed (a documented default where neither dataset measures it).
"""
import json
import sys
from pathlib import Path

# OpTC object/action -> OCSF class:activity. None excludes the event type: PROCESS OPEN (handle
# opens), FLOW MESSAGE (per-message records), and FILE READ have no counterpart in typical EDR
# telemetry; THREAD create/terminate has no OCSF class.
OPTC_MAPPING = {
    ("PROCESS", "CREATE"): "process_activity:1",
    ("PROCESS", "TERMINATE"): "process_activity:2",
    ("PROCESS", "OPEN"): None,
    ("THREAD", "REMOTE_CREATE"): "process_activity:4",
    ("THREAD", "CREATE"): "other:99",
    ("THREAD", "TERMINATE"): "other:99",
    ("FLOW", "START"): "network_activity:1",
    ("FLOW", "OPEN"): "network_activity:7",
    ("FLOW", "MESSAGE"): None,
    ("FILE", "CREATE"): "file_activity:1",
    ("FILE", "WRITE"): "file_activity:3",
    ("FILE", "MODIFY"): "file_activity:3",
    ("FILE", "DELETE"): "file_activity:4",
    ("FILE", "RENAME"): "file_activity:5",
    ("FILE", "READ"): None,
    ("MODULE", "LOAD"): "module_activity:1",
    ("REGISTRY", "EDIT"): "win/registry_value_activity:3",
    ("REGISTRY", "ADD"): "win/registry_value_activity:2",
    ("REGISTRY", "REMOVE"): "win/registry_value_activity:4",
    ("TASK", "CREATE"): "scheduled_job_activity:1",
    ("TASK", "MODIFY"): "scheduled_job_activity:2",
    ("TASK", "DELETE"): "scheduled_job_activity:3",
    ("TASK", "START"): "scheduled_job_activity:6",
    ("USER_SESSION", "LOGIN"): "authentication:1",
    ("USER_SESSION", "INTERACTIVE"): "authentication:1",
    ("USER_SESSION", "REMOTE"): "authentication:1",
    ("USER_SESSION", "UNLOCK"): "authentication:1",
    ("USER_SESSION", "LOGOUT"): "authentication:2",
    ("USER_SESSION", "GRANT"): "other:99",
}

# LANL logon-type names -> Windows logon type IDs (as in Windows logon events and OCSF logon_type_id).
LOGON_TYPES = {"Interactive": 2, "Network": 3, "Batch": 4, "Service": 5, "Unlock": 7,
               "NetworkCleartext": 8, "NewCredentials": 9, "RemoteInteractive": 10,
               "CachedInteractive": 11}

# Generic Windows system binaries kept from OpTC's top names; lab-specific tools are dropped.
WINDOWS_BINARIES = {
    "cmd.exe", "conhost.exe", "ping.exe", "reg.exe", "schtasks.exe", "taskhostw.exe", "svchost.exe",
    "taskkill.exe", "bcdedit.exe", "searchfilterhost.exe", "searchprotocolhost.exe", "rundll32.exe",
    "wmiprvse.exe", "dllhost.exe", "backgroundtaskhost.exe", "runtimebroker.exe", "powershell.exe",
    "net.exe", "net1.exe", "netsh.exe", "sc.exe", "wermgr.exe", "werfault.exe", "consent.exe",
    "smartscreen.exe", "sppsvc.exe", "tiworker.exe", "trustedinstaller.exe", "msiexec.exe",
    "wevtutil.exe", "whoami.exe", "ipconfig.exe", "tasklist.exe", "find.exe", "findstr.exe",
    "cscript.exe", "wscript.exe", "explorer.exe", "lsass.exe", "services.exe", "winlogon.exe",
    "csrss.exe", "smss.exe", "wininit.exe", "spoolsv.exe", "audiodg.exe", "ctfmon.exe",
    "sihost.exe", "userinit.exe", "dwm.exe", "fontdrvhost.exe", "mousocoreworker.exe",
    "usoclient.exe", "compattelrunner.exe", "gpupdate.exe", "mpcmdrun.exe", "msmpeng.exe",
    "nissrv.exe", "securityhealthservice.exe", "wmiadap.exe", "wmiapsrv.exe", "logonui.exe",
    "lodctr.exe", "unregmp2.exe", "musnotification.exe", "sdclt.exe", "systeminfo.exe",
    "hostname.exe", "query.exe", "quser.exe", "qwinsta.exe", "arp.exe", "route.exe", "nslookup.exe",
    "certutil.exe", "bitsadmin.exe", "vssadmin.exe", "wbadmin.exe", "icacls.exe", "attrib.exe",
    "timeout.exe", "chcp.com", "more.com", "mode.com", "tree.com", "xcopy.exe", "robocopy.exe",
}


def results(path):
    """Rows of a DuckDB -json output file (one JSON array per statement, possibly multi-line)."""
    rows, text = [], Path(path).read_text()
    decoder = json.JSONDecoder()
    index = 0
    while index < len(text):
        if text[index] == "[":
            value, end = decoder.raw_decode(text, index)
            rows.extend(value)
            index = end
        else:
            index += 1
    return rows


def stat(rows, name):
    return [r for r in rows if r["stat"] == name]


def one(rows, name):
    found = stat(rows, name)
    if len(found) != 1:
        raise SystemExit(f"Expected one {name} row, found {len(found)}")
    return found[0]


def main():
    if len(sys.argv) != 4:
        sys.exit(__doc__)
    lanl_dir, optc_dir, out = Path(sys.argv[1]), Path(sys.argv[2]), Path(sys.argv[3])
    lanl = results(lanl_dir / "lanl-stats.json")
    auth = results(lanl_dir / "lanl-auth-stats.json")
    optc = results(optc_dir / "optc-stats.json")
    per_process = {r["kind"]: r for r in stat(optc, "O6x_per_process")}
    heartbeat_free_flows = one(optc, "O7x_heartbeat_excluded")["flows"]
    provenance = {}

    # Event mix (OpTC, measured), heartbeat flows excluded; DNS added from LANL (derived).
    counts = {}
    for row in stat(optc, "O1_mix"):
        key = OPTC_MAPPING.get((row["object"], row["action"]), "other:99")
        if key is None:
            continue
        events = row["events"]
        if (row["object"], row["action"]) == ("FLOW", "START"):
            events = heartbeat_free_flows
        counts[key] = counts.get(key, 0) + events
    s1 = one(lanl, "S1_starts_per_computer_hour")
    s7 = one(lanl, "S7_dns_per_computer_hour")
    # OpTC's sample has no DNS events: DNS lookups per process launch from LANL medians.
    counts["dns_activity:1"] = counts["process_activity:1"] * s7["lookups_p50"] / s1["p50"]
    total = sum(counts.values())
    event_mix = {k: v / total for k, v in sorted(counts.items(), key=lambda x: -x[1])}
    provenance["platforms.win.eventMix"] = (
        "measured: DARPA OpTC benign 19 Sep 2019, 50 hosts, 1 h; multicast heartbeat flows, process "
        "handle opens, per-message flows, and file reads excluded. dns_activity derived: LANL 2015 "
        "DNS lookups p50 / process starts p50 per computer-hour, times OpTC launches.")

    o5 = one(optc, "O5_kids_per_parent")
    o3 = one(optc, "O3_cmdline")
    o4 = one(optc, "O4_images")
    s3 = one(lanl, "S3_names_busiest_hour")
    life = one(optc, "O5_lifetime_ms")
    launches = o3["creates"]
    vocabulary = [[r["name"], r["n"]] for r in stat(optc, "O4b_top_images")
                  if r["name"] in WINDOWS_BINARIES]
    provenance["processes.vocabulary"] = (
        "measured: OpTC top executable names, restricted to generic Windows system binaries; "
        "counts relative to OpTC launches.")
    provenance["processes.distinct_basenames,top*_share"] = (
        "measured: LANL 2015 busiest hour (real users; OpTC's emulated users run only "
        f"{o4['distinct_images']} executables).")
    provenance["processes.distinct_cmdlines,cmdline_len"] = "measured: OpTC process creates."
    provenance["lifetime"] = "measured: OpTC create -> terminate by host and pid (1 ms resolution)."
    provenance["perMachineHour.process_launch"] = (
        "measured: LANL 2015 process starts per computer-hour; only the p99/p50 ratio is used.")
    provenance["platforms.win.processTree"] = "measured: OpTC children per (host, ppid)."
    provenance["linkage"] = (
        "measured: OpTC events per (host, pid, hour), heartbeat excluded. dns_request assumed "
        "(p50 1, p99 8): neither dataset links DNS lookups to processes.")
    provenance["dns"] = (
        "measured: LANL 2015 distinct resolved names (internal hosts, single-label, so registered "
        "domains = names).")
    provenance["network"] = (
        "measured: OpTC outbound TCP and UDP flow starts, protocol mix, top destination ports, and "
        "distinct destinations. Inbound and ICMP flows dropped: ports were not measured for them.")
    provenance["fileWrites"] = "measured: OpTC file creates and writes by extension."
    provenance["logonTypes"] = (
        "measured: LANL 2015 logon events (domain-controller heavy: mostly network and service).")
    provenance["platformMix"] = "measured: both datasets cover Windows hosts only."

    flows = {(r["l4protocol"], r["direction"]): r for r in stat(optc, "O7_flows")}
    ports = {}
    for r in stat(optc, "O7_top_ports"):
        ports.setdefault(r["l4protocol"], {})[r["dest_port"]] = r["flows"]
    network = []
    for protocol in ("6", "17"):
        row = flows.get((protocol, "outbound"))
        if not row:
            continue
        network.append({
            "protocol": int(protocol), "connectiondirection": 0, "connections": row["flows"],
            "distinct_remote_ips": row["distinct_dest_ips"],
            "distinct_remote_ports": row["distinct_dest_ports"],
            "topRemotePorts": ports.get(protocol, {})})

    def link(kind, fallback=(1, 8)):
        r = per_process.get(kind)
        return ({"events_per_process_p50": r["p50"], "events_per_process_p99": r["p99"]} if r
                else {"events_per_process_p50": fallback[0], "events_per_process_p99": fallback[1]})

    archetype = {
        "name": "public-windows",
        "platformMix": {"win": 1.0},
        "platforms": {"win": {
            "eventMix": event_mix,
            "processTree": {"launches": launches, "parents": o5["parents"],
                            "kids_p50": o5["p50"], "kids_p90": o5["p90"], "kids_p99": o5["p99"]}}},
        "perMachineHour": {"process_launch": {"per_machine_p50": s1["p50"],
                                              "per_machine_p90": s1["p90"],
                                              "per_machine_p99": s1["p99"]}},
        "lifetime": {"lifetime_ms_p50": life["p50"], "lifetime_ms_p90": life["p90"]},
        "processes": {
            "launches": launches, "distinct_basenames": s3["distinct_names"],
            "distinct_cmdlines": o3["distinct_cmdlines"],
            "cmdline_len_p50": o3["len_p50"], "cmdline_len_p99": o3["len_p99"],
            "top10_share": s3["top10_share"], "top100_share": s3["top100_share"],
            "top1000_share": s3["top1000_share"], "vocabulary": vocabulary},
        "linkage": {"dns_request": {"events_per_process_p50": 1, "events_per_process_p99": 8},
                    "network_connection": link("FLOW"), "file_write": link("FILE")},
        "dns": {"distinct_domains": one(lanl, "S7_dns_names_all")["distinct_names"],
                "distinct_registered_domains": one(lanl, "S7_dns_names_all")["distinct_names"]},
        "network": network,
        "fileWrites": {r["extension"]: {"writes": r["events"], "distinct_paths": r["distinct_paths"]}
                       for r in stat(optc, "O8_file_ext") if r["extension"]},
        "logonTypes": {str(LOGON_TYPES[r["logon_type"]]): {"logons": r["logons"]}
                       for r in stat(auth, "A1_logon_type") if r["logon_type"] in LOGON_TYPES},
    }
    profile = {
        "profileVersion": 1,
        "source": "public",
        "description": "LANL 2015 (CC0) and DARPA OpTC (public domain) aggregates only.",
        "sources": {"lanl2015": "https://csr.lanl.gov/data/cyber1/",
                    "optc": "https://github.com/FiveDirections/OpTC-data"},
        "provenance": provenance,
        "archetypes": [archetype],
    }
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(profile, indent=1) + "\n")
    print(f"Wrote {out}")


if __name__ == "__main__":
    main()
