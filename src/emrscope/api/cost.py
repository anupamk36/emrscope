"""Regional AWS list-price estimates, not account billing data."""
import json
import math
from collections import Counter

from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

_CONFIG = Config(connect_timeout=3, read_timeout=5, retries={"total_max_attempts": 2})
_EC2_NOTE = ("Linux EC2 On-Demand + EMR list rates, including for Spot nodes. "
             "Excludes storage, transfer and discounts.")


def _rates(client, service, region, **filters):
    params = [{"Type": "TERM_MATCH", "Field": k, "Value": v}
              for k, v in {"regionCode": region, **filters}.items()]
    for page in client.get_paginator("get_products").paginate(ServiceCode=service, Filters=params):
        for item in page["PriceList"]:
            product = json.loads(item)
            for term in product["terms"]["OnDemand"].values():
                for dim in term["priceDimensions"].values():
                    usd = float(dim["pricePerUnit"]["USD"])
                    if math.isfinite(usd) and usd > 0:
                        yield product["product"]["attributes"]["usagetype"], dim["unit"], usd


def _cluster_rate(client, region, kind):
    ec2 = _rates(client, "AmazonEC2", region, instanceType=kind, operatingSystem="Linux",
                 tenancy="Shared", preInstalledSw="NA", capacitystatus="Used", operation="RunInstances")
    emr = _rates(client, "ElasticMapReduce", region, instanceType=kind, softwareType="EMR")
    total = 0
    for rates in (ec2, emr):
        prices = {usd for usage, unit, usd in rates if unit == "Hrs" and usage.endswith("BoxUsage:" + kind)}
        if len(prices) != 1:
            raise ValueError("Missing or ambiguous instance rate")
        total += prices.pop()
    return total


def preview(session, cluster):
    capacity = cluster["capacity"]
    if not capacity:
        return
    if any(group.get("count") is None for group in capacity):
        cluster["rate_note"] = "Capacity units are not node counts. Enter a rate or wait for instance history."
        return
    counts = Counter()
    for group in capacity:
        counts[group["types"]] += group["count"]
    try:
        pricing = session.client("pricing", region_name="us-east-1", config=_CONFIG)
        total = sum(n * _cluster_rate(pricing, cluster["region"], kind) for kind, n in counts.items() if n)
        if total <= 0:
            raise ValueError("No requested instances")
        cluster.update(hourly_usd=round(total, 6), rate_note="Requested instance counts. " + _EC2_NOTE)
    except (ClientError, BotoCoreError, KeyError, TypeError, ValueError):
        cluster["rate_note"] = "No list-price estimate. Check requested counts and pricing:GetProducts access."


def _instance_hours(emr, keys):
    clusters = {}
    for key in keys:
        cid, sid = key.split("__")
        step = emr.describe_step(ClusterId=cid, StepId=sid)["Step"]["Status"]["Timeline"]
        start, end = step["StartDateTime"], step["EndDateTime"]
        if cid not in clusters:
            pages = emr.get_paginator("list_instances").paginate(ClusterId=cid)
            clusters[cid] = [node for page in pages for node in page["Instances"]]
        hours = Counter()
        for node in clusters[cid]:
            timeline = node["Status"]["Timeline"]
            stop = timeline.get("EndDateTime")
            if not stop and node["Status"].get("State") == "TERMINATED":
                raise ValueError("Missing termination time")
            seconds = (min(stop or end, end) - max(timeline["CreationDateTime"], start)).total_seconds()
            if seconds > 0:
                hours[node["InstanceType"]] += seconds / 3600
        if not hours:
            raise ValueError("No instance history during step")
        yield hours


def _serverless(client, region, arch, flex, metrics):
    if arch not in ("ARM64", "X86_64"):
        raise ValueError("Missing architecture")
    prefix = ("FLEX-" if flex else "") + ("ARM-" if arch == "ARM64" else "")
    rates = {usage.split("EMR-SERVERLESS-")[-1]: usd for usage, unit, usd in
             _rates(client, "ElasticMapReduce", region, productFamily="EMR Serverless")
             if unit == ("vCPU-Hours" if usage.endswith("vCPUHours") else "GB-Hours")}
    prices = {"vCPUHour": rates[prefix + "vCPUHours"], "memoryGBHour": rates[prefix + "MemoryGBHours"],
              "storageGBHour": rates["StorageGBHours"]}
    return [sum(row["billed_" + key] * usd for key, usd in prices.items()) for row in metrics]


def estimate(session, region, run, comparison, reports):
    try:
        pricing = session.client("pricing", region_name="us-east-1", config=_CONFIG)
        if run["mode"] == "serverless":
            arch = run.get("architecture") or (reports[0] or {}).get("run", {}).get("details", {}).get("architecture")
            flex = run.get("flex", False)
            totals = _serverless(pricing, region, arch, flex, comparison["metrics"])
            basis = f"Serverless {arch}{' Flex' if flex else ''} billed vCPU, memory and storage hours. Excludes idle capacity."
        else:
            hours = list(_instance_hours(session.client("emr", config=_CONFIG), comparison["run_keys"]))
            rates = {kind: _cluster_rate(pricing, region, kind) for kind in set().union(*hours)}
            totals = [sum(count * rates[kind] for kind, count in row.items()) for row in hours]
            basis = "Full cluster during each step, not a share of concurrent work. " + _EC2_NOTE
        if len(totals) != 2 or not all(math.isfinite(t) and t >= 0 for t in totals):
            raise ValueError("Incomplete cost comparison")
        return {"baseline": round(totals[0], 6), "candidate": round(totals[1], 6),
                "basis": f"{region} AWS list prices. {basis}"}
    except ClientError as exc:
        return {"error": f"AWS {exc.operation_name}: {exc.response['Error']['Code']}. Check read permissions."}
    except BotoCoreError:
        return {"error": "Could not reach AWS pricing or EMR. Refresh results to retry."}
    except (KeyError, TypeError, ValueError):
        return {"error": "Incomplete billed usage, architecture or regional rates." if run["mode"] == "serverless"
                else "Incomplete step or instance history, or no matching EC2 and EMR regional rates."}
