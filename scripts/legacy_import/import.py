"""Import an extracted Deposit 1.x graph into a fresh Deposit 2.x Namespace."""

import argparse
import hashlib
import json
import math
import mimetypes
import os
import re
import sys
from datetime import UTC, date, datetime, time
from decimal import Decimal
from getpass import getpass
from pathlib import Path
from tempfile import TemporaryDirectory
from time import perf_counter
from uuid import UUID, uuid4
from zipfile import ZipFile

from deposit import Client, DepositError, TypedList, TypedValue
from neo4j import GraphDatabase


KINDS = {
    "classes": "Class", "objects": "Object", "descriptors": "Descriptor",
    "geometries": "DGeometry", "memberships": "Membership", "relationships": "Relationship",
    "classRelationships": "ClassRelationship", "patterns": "Pattern",
    "userTools": "UserTool", "resources": "DResource",
}
TEMPORAL = {
    "Date": date, "Time": time, "LocalTime": time,
    "DateTime": datetime, "LocalDateTime": datetime,
}
SAMPLE_IDS = {66253, 67312, 68491}
SAMPLE_FIELDS = {"Reconstruction", "Id", "Date_Created", "Date_Modified", "SW_Version"}
LAP_PATHS = {
    ("Arc", "Geometry"), ("Break", "Geometry"), ("Inflection", "Geometry"),
    ("Measure", "Geometry"), ("Sample", "Profile"), ("Detail", "Geometry"),
    ("Photo", "Mask"),
}
POLYGON_RING = re.compile(r"POLYGON\s*(Z)?\s*\(\s*\(([^()]*)\)\s*\)", re.IGNORECASE)
LINESTRING = re.compile(r"LINESTRING\s*(Z)?\s*\(([^()]*)\)", re.IGNORECASE)


def geometry_policy(cls, field, value):
    if value["geometryType"] == "Polygon":
        if (cls, field) in LAP_PATHS:
            return "LineString"
        if (cls, field) == ("Sample", "Geometry"):
            return "Polygon"
    return None


def polygon_ring(wkt):
    match = POLYGON_RING.fullmatch(wkt.strip())
    if match is None or not match[2].strip():
        raise ValueError("Expected a nonempty single-ring Polygon for LAP conversion")
    return match[1], match[2]


def vertex(token):
    return tuple(map(float, token.split()))


def is_collapsed(ring):
    first, separator, rest = ring.partition(",")
    if not separator:
        raise ValueError("Expected at least two vertices in a LAP path")
    origin = vertex(first)
    return (len(origin) in (2, 3) and all(map(math.isfinite, origin))
            and all(vertex(point) == origin for point in rest.split(",")))


def convert_geometry(cls, field, value):
    policy = geometry_policy(cls, field, value)
    if policy is None:
        return value
    z, ring = polygon_ring(value["wkt"])
    dimension = " Z" if z else ""
    if policy == "LineString":
        if is_collapsed(ring):
            return None
        return dict(value, geometryType=policy, wkt=f"LINESTRING{dimension}({ring})")
    first, _, rest = ring.partition(",")
    if vertex(first) == vertex(rest.rsplit(",", 1)[-1]):
        return value
    return dict(value, wkt=f"POLYGON{dimension}(({ring}, {first.strip()}))")


def infer_type(kinds):
    if not kinds:
        return "String"
    if len(kinds) == 1:
        return next(iter(kinds))
    if kinds == {"Integer", "Float"}:
        return "Float"
    raise ValueError(f"Incompatible legacy types: {', '.join(sorted(kinds))}")


def python_value(kind, value):
    if kind is None:
        return None
    if kind in TEMPORAL:
        return TEMPORAL[kind].fromisoformat(value)
    if kind == "DDict":
        return {
            key: TypedValue(tag or "String", python_value(tag, item))
            for key, (tag, item) in value.items()
        }
    if kind == "List":
        item_type = infer_type({tag for tag, _ in value if tag is not None})
        return TypedList((python_value(tag, item) for tag, item in value), item_type=item_type)
    return value


def object_classes(source):
    memberships = {oid: cls for oid, cls, _ in source["objects"]}
    classless = {oid for oid, cls in memberships.items() if cls is None}
    if not classless:
        return memberships
    path = Path(source["source"])
    sample_fields = next((fields for name, _, fields in source["classes"] if name == "Sample"), {})
    if ((path.parent.name, path.name) != ("LAP_test_large", "lap_test_large.pickle")
            or classless != SAMPLE_IDS or not SAMPLE_FIELDS <= sample_fields.keys()
            or any(not SAMPLE_FIELDS <= values.keys()
                   for oid, _, values in source["objects"] if oid in classless)):
        raise ValueError(f"Unresolved classless objects: {sorted(classless)}")
    for oid in sorted(classless):
        memberships[oid] = "Sample"
        print(f"Assigned classless object {oid} to Sample")
    return memberships


def descriptor_types(source, memberships):
    orders = {name: fields.copy() for name, _, fields in source["classes"]}
    observed = {}
    for oid, _, values in source["objects"]:
        for field, (kind, _) in values.items():
            observed.setdefault((memberships[oid], field), set())
            if kind is not None:
                observed[memberships[oid], field].add(kind)
    for oid, field, location, filename in source["omissions"]:
        observed.setdefault((memberships[oid], field), set()).add("DResource")
        print(f"Source omission retained for object {oid}, {field!r}: {location!r} ({filename!r})")
    for cls, field in observed:
        if field not in orders[cls]:
            orders[cls][field] = source["descriptorOrder"][field]
    declarations = {}
    for cls, fields in orders.items():
        declarations[cls] = {}
        for field, order in fields.items():
            kinds = observed.get((cls, field), set())
            try:
                if (cls, field) == ("Photo", "Angle"):
                    if kinds - {"Float", "Integer", "String"}:
                        raise ValueError(f"Unexpected Angle types: {', '.join(sorted(kinds))}")
                    kind = "Float"
                else:
                    kind = infer_type(kinds)
            except ValueError as exc:
                raise ValueError(f"{cls}.{field}: {exc}") from exc
            declarations[cls][field] = (kind, order)
    return declarations


def build_snapshot(source):
    namespace = str(uuid4())
    graph = {category: [] for category in KINDS}
    providers = {}
    digests = {}
    resources = {}
    memberships = object_classes(source)
    declarations = descriptor_types(source, memberships)

    def row(kind, **fields):
        return dict(kind=kind, id=str(uuid4()), namespaceId=namespace, **fields)

    def resource(path, filename):
        key = (path, filename)
        if key not in resources:
            path = Path(path)
            if path not in digests:
                with path.open("rb") as stream:
                    size = os.fstat(stream.fileno()).st_size
                    digest = hashlib.file_digest(stream, "sha256").hexdigest()
                digests[path] = size, digest
            size, digest = digests[path]
            entry = f"resources/{digest}"
            media_type = mimetypes.guess_file_type(filename)[0] or "application/octet-stream"
            record = dict(kind="DResource", id=str(uuid4()), filename=filename, mediaType=media_type,
                          bytes=size, sha256=digest, entry=entry)
            graph["resources"].append(record)
            providers.setdefault(entry, path)
            resources[key] = record["id"]
        return {"resourceId": resources[key]}

    class_ids = {}
    for name, order, _ in source["classes"]:
        cls = row("Class", name=name, order=order, descriptors=[])
        class_ids[name] = cls["id"]
        cls["descriptors"].extend(
            row("ClassDescriptor", classId=cls["id"], name=field, type=kind, order=field_order)
            for field, (kind, field_order) in declarations[name].items()
        )
        graph["classes"].append(cls)

    object_ids = {}
    for oid, _, values in source["objects"]:
        cls = memberships[oid]
        class_id = class_ids[cls]
        obj = row("Object", classId=class_id)
        object_id = object_ids[oid] = obj["id"]
        graph["objects"].append(obj)
        graph["memberships"].append(row("Membership", objectId=object_id, classId=class_id))
        for field, (kind, value) in values.items():
            target_type, _ = declarations[cls][field]
            descriptor = row("Descriptor", objectId=object_id, name=field)
            try:
                if kind == "DGeometry":
                    value = convert_geometry(cls, field, value)
                    if value is None:
                        print(f"Warning: omitted collapsed geometry on object {oid}, {cls}.{field}: "
                              "all vertices have the same coordinates", file=sys.stderr)
                        continue
                    metadata = {k: v for k, v in value.items() if k != "geometryType"}
                    geometry = row("DGeometry", descriptorId=descriptor["id"], **value)
                    descriptor["geometryId"] = geometry["id"]
                    graph["geometries"].append(geometry)
                    converted = metadata
                elif kind == "DResource":
                    converted = resource(*value)
                elif (cls, field) == ("Photo", "Angle") and kind == "String":
                    converted = float(value)
                    if converted == 0 and Decimal(value) != 0:
                        raise ValueError("Numeric string underflows Float")
                else:
                    converted = python_value(kind, value)
                descriptor["value"] = TypedValue(target_type, converted).to_dict(format="exchange")["value"]
            except (OSError, ValueError, TypeError, ArithmeticError) as exc:
                raise ValueError(f"Object {oid}, {cls}.{field}: {exc}") from exc
            graph["descriptors"].append(descriptor)

    class_edges = dict.fromkeys(tuple(edge) for edge in source["classRelationships"])
    for start, end, label, weight in source["relationships"]:
        relation = row("Relationship", sourceId=object_ids[start], targetId=object_ids[end], label=label)
        if weight is not None:
            relation["weight"] = TypedValue("Float", weight).to_dict(format="exchange")["value"]
        graph["relationships"].append(relation)
        class_edges.setdefault((memberships[start], memberships[end], label))
    graph["classRelationships"] = [
        row("ClassRelationship", sourceId=class_ids[start], targetId=class_ids[end], label=label)
        for start, end, label in class_edges
    ]
    manifest = dict(sourceNamespaceId=namespace, name=Path(source["source"]).stem, description="",
                    historyMode="disabled", exportedRevision=0, createdAt=datetime.now(UTC).isoformat(),
                    rootIds=[], scope="namespace")
    return {"manifest": manifest, "graph": graph}, providers


def same_value(kind, expected, actual):
    if expected == actual:
        return True
    if expected is None or actual is None:
        return False
    if kind in TEMPORAL:
        return python_value(kind, expected) == python_value(kind, actual)
    if kind == "DDict":
        return expected.keys() == actual.keys() and all(
            item["type"] == actual[key]["type"]
            and same_value(item["type"], item["value"], actual[key]["value"])
            for key, item in expected.items()
        )
    if kind == "List":
        return expected["itemType"] == actual["itemType"] and all(
            same_value(expected["itemType"], a, b)
            for a, b in zip(expected["items"], actual["items"], strict=True)
        )
    return False


def verify(namespace, archive, revision, source, snapshot, mappings, coordinates):
    graph = snapshot["graph"]
    with archive.open("manifest.json") as stream:
        manifest = json.load(stream)
    if (mappings["Namespace"] != {snapshot["manifest"]["sourceNamespaceId"]: namespace}
            or manifest["sourceNamespaceId"] != namespace or manifest["historyMode"] != "disabled"):
        raise ValueError("Read-back Namespace differs from the applied target")
    if manifest["exportedRevision"] != revision:
        raise ValueError("Read-back was exported at a different revision than the applied import")

    field_types = {
        (cls["id"], decl["name"]): decl["type"]
        for cls in graph["classes"] for decl in cls["descriptors"]
    }
    object_types = {obj["id"]: obj["classId"] for obj in graph["objects"]}
    with archive.open("graph.json") as stream:
        target_graph = json.load(stream)
    if target_graph.keys() != graph.keys():
        raise ValueError("Read-back graph categories differ from the imported graph")
    source_geometries = {
        (obj["id"], field): (oid, cls or "Sample", value)
        for (oid, cls, fields), obj in zip(source["objects"], graph["objects"], strict=True)
        for field, (kind, value) in fields.items() if kind == "DGeometry"
    }
    original_by_geometry = {
        row["geometryId"]: (row["name"], *source_geometries.pop((row["objectId"], row["name"])))
        for row in graph["descriptors"] if "geometryId" in row
    }
    for (_, field), (oid, cls, value) in source_geometries.items():
        if geometry_policy(cls, field, value) != "LineString" or not is_collapsed(polygon_ring(value["wkt"])[1]):
            raise ValueError(f"Object {oid}, {cls}.{field}: expected geometry is missing from the import")

    def check_geometry(expected, actual):
        if actual is None or any(actual.get(key) != expected[key] for key in expected if key != "wkt"):
            return False
        if expected["wkt"] == actual["wkt"]:
            return True
        options = {key: expected[key] for key in ("srid", "verticalSrid")}
        return coordinates(expected["wkt"], options) == coordinates(actual["wkt"], options)

    def check_original_geometry(expected, actual):
        field, oid, cls, original = original_by_geometry[expected["id"]]
        policy = geometry_policy(cls, field, original)
        if policy is None:
            return check_geometry(original, actual)
        if actual["geometryType"] != policy or any(
            actual.get(key) != original[key] for key in ("srid", "verticalSrid", "axisOrder", "dimensions")
        ):
            return False
        z, ring = polygon_ring(original["wkt"])
        if policy == "LineString":
            if is_collapsed(ring):
                raise ValueError(f"Object {oid}, {cls}.{field}: collapsed geometry was imported")
            match = LINESTRING.fullmatch(actual["wkt"].strip())
            if match is None:
                return False
            actual_z, actual_ring = match.groups()
        else:
            first = vertex(ring.split(",", 1)[0])
            actual_z, actual_ring = polygon_ring(actual["wkt"])
            if first != vertex(ring.rsplit(",", 1)[-1]):
                actual_ring, separator, closure = actual_ring.rpartition(",")
                if not separator or vertex(closure) != first:
                    return False
        if bool(z) != bool(actual_z):
            return False
        return ring == actual_ring or (
            list(map(vertex, ring.split(","))) == list(map(vertex, actual_ring.split(",")))
        )

    def check_record(expected, actual):
        kind = expected["kind"]
        endpoint_kind = "Class" if kind == "ClassRelationship" else "Object"
        refs = {"id": kind, "classId": "Class", "objectId": "Object",
                "descriptorId": "Descriptor", "geometryId": "DGeometry",
                "sourceId": endpoint_kind, "targetId": endpoint_kind}
        for key, value in expected.items():
            if key in refs:
                match = actual[key] == mappings[refs[key]][value]
            elif key == "namespaceId":
                match = actual[key] == namespace
            elif key == "descriptors":
                by_id = {field["id"]: field for field in actual[key]}
                if len(actual[key]) != len(value) or len(by_id) != len(value):
                    raise ValueError(f"Read-back declarations differ for Class {expected['name']!r}")
                for field in value:
                    check_record(field, by_id[mappings["ClassDescriptor"][field["id"]]])
                match = True
            elif key == "value":
                target = actual[key]
                declared = field_types[object_types[expected["objectId"]], expected["name"]]
                if declared == "DGeometry" and value is not None:
                    match = check_geometry(value, target)
                elif declared == "DResource" and value is not None:
                    match = target == {"resourceId": mappings["DResource"][value["resourceId"]]}
                else:
                    match = same_value(declared, value, target)
            elif key == "wkt":
                match = check_original_geometry(expected, actual)
            elif key in ("srid", "verticalSrid"):
                match = actual.get(key) == value
            else:
                match = actual[key] == value
            if not match:
                raise ValueError(f"Read-back {kind} {actual['id']} differs in {key}")
        if kind == "Relationship" and expected.get("weight") != actual.get("weight"):
            raise ValueError(f"Read-back Relationship {actual['id']} has a different weight")

    verified_entries = set()
    for category, rows in graph.items():
        kind = KINDS[category]
        ids = mappings[kind]
        expected = {ids[row["id"]]: row for row in rows}
        if len(expected) != len(rows) or len(ids) != len(rows):
            raise ValueError(f"Apply did not map every {kind} to a distinct identity")
        for actual in target_graph[category]:
            row = expected.pop(actual["id"], None)
            if row is None:
                raise ValueError(f"Unexpected read-back {kind} {actual['id']}")
            check_record(row, actual)
            if kind == "DResource":
                entry = row["entry"]
                if entry not in verified_entries:
                    with archive.open(entry) as stream:
                        if archive.getinfo(entry).file_size != row["bytes"] or (
                            hashlib.file_digest(stream, "sha256").hexdigest() != row["sha256"]
                        ):
                            raise ValueError(f"Read-back file bytes differ for {row['filename']!r}")
                    verified_entries.add(entry)
        if expected:
            raise ValueError(f"Read-back is missing {len(expected)} {kind} records")


def report_operation(operation_id, lookup):
    try:
        state = lookup()["state"]
    except Exception:
        state = "unknown"
    print(f"Operation {operation_id} server state: {state}", file=sys.stderr, flush=True)


def migrate(client, args, password, source, snapshot, providers):
    selector = {"id": str(args.namespace)}
    token = client.login(args.deposit_user, password)
    try:
        target = client.get_namespace(token, selector)
        if target["historyMode"] != "disabled":
            raise ValueError("The destination Namespace must have history disabled")
    finally:
        client.logout(token)
    with client.open_store(selector, username=args.deposit_user, password=password) as store:
        print(f"Selected Namespace {store.namespace_id}", flush=True)
        analysis_id = client.new_operation_id()
        started = perf_counter()
        try:
            with store.from_dict(snapshot, resources=providers, operation_id=analysis_id) as analysis:
                graph = snapshot["graph"]
                if (analysis.state != "PLAN_READY" or not analysis.plan_id or analysis["conflicts"]
                        or analysis["revision"] != 0):
                    raise ValueError(f"Analysis did not produce a conflict-free plan for a fresh Namespace "
                                     f"({analysis.state}, revision {analysis['revision']})")
                summary = dict(analysis["summary"].items())
                if summary["createObjects"] != len(graph["objects"]) or summary["reuseObjects"] != 0:
                    raise ValueError("Analysis would reuse or omit source objects")
                plan_id = analysis.plan_id
        except (Exception, KeyboardInterrupt) as exc:
            if isinstance(exc, DepositError) and hasattr(exc, "import_result"):
                with exc.import_result:
                    print(f"Analysis conflicts: {len(exc.import_result['conflicts'])}", file=sys.stderr)
            report_operation(analysis_id, lambda: store.get_operation(analysis_id))
            raise
        print(f"Transfer and analysis: {perf_counter() - started:.3f} s, PLAN_READY "
              f"(operation {analysis_id}, plan {plan_id})", flush=True)

        apply_id = client.new_operation_id()
        started = perf_counter()
        try:
            with store.import_apply(plan_id, operation_id=apply_id) as applied:
                if applied.state != "APPLIED":
                    raise ValueError(f"Unexpected apply state {applied.state}")
                revision = applied["revision"]
                print(f"Apply: {perf_counter() - started:.3f} s, APPLIED at revision {revision} "
                      f"(operation {apply_id})", flush=True)
                mappings = {kind: dict(rows.items()) for kind, rows in applied["identityMappings"].items()}
        except (Exception, KeyboardInterrupt):
            report_operation(apply_id, lambda: store.get_operation(apply_id))
            raise

        receipt = store.get_operation(apply_id)
        if receipt["state"] != "COMMITTED":
            raise ValueError(f"Apply operation {apply_id} server state: {receipt['state']}")
        print(f"Operation {apply_id} COMMITTED", flush=True)
        started = perf_counter()
        with TemporaryDirectory() as directory:
            path = Path(directory) / "readback.zip"
            with store.export_exchange() as bundle:
                bundle.save(path)
            token = client.login(args.deposit_user, password)
            try:
                client.set_active_namespace(token, selector)

                def coordinates(wkt, options):
                    return client.wkt_to_coordinates(token, wkt, options)["coordinates"]

                with ZipFile(path) as archive:
                    verify(store.namespace_id, archive, revision, source, snapshot, mappings, coordinates)
            finally:
                client.logout(token)
        print(f"Verification: {perf_counter() - started:.3f} s, graph and file bytes match", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("input", type=Path, help="Intermediate JSON from extract.py")
    parser.add_argument("--uri", required=True, help="Neo4j Bolt URI")
    parser.add_argument("--database", default="neo4j")
    parser.add_argument("--bolt-user", required=True)
    parser.add_argument("--deposit-user", required=True)
    parser.add_argument("--namespace", type=UUID, required=True,
                        help="UUID of a fresh history-disabled disposable Namespace")
    args = parser.parse_args()
    started = perf_counter()
    try:
        with args.input.open(encoding="utf-8") as stream:
            source = json.load(stream)
        snapshot, providers = build_snapshot(source)
        graph = snapshot["graph"]
        by_member = {record["entry"]: record["bytes"] for record in graph["resources"]}
        references = sum(
            isinstance(row["value"], dict) and "resourceId" in row["value"]
            for row in graph["descriptors"]
        )
        print(f"Conversion: {perf_counter() - started:.3f} s, "
              + ", ".join(f"{len(rows)} {cat}" for cat, rows in graph.items() if rows)
              + f", {references} file references, {sum(by_member.values())} resource bytes to transfer",
              flush=True)
        bolt_password = os.environ.get("DEPOSIT_BOLT_PASSWORD") or getpass("Neo4j password: ")
        password = os.environ.get("DEPOSIT_PASSWORD") or getpass("Deposit password: ")
        with GraphDatabase.driver(args.uri, auth=(args.bolt_user, bolt_password)) as driver:
            with Client(driver, database=args.database) as client:
                migrate(client, args, password, source, snapshot, providers)
    except (Exception, KeyboardInterrupt) as exc:
        sys.exit(f"Migration did not complete verification: {exc}")
    print(f"Import and verification complete: {perf_counter() - started:.3f} s")


if __name__ == "__main__":
    main()
