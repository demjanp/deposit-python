"""Extract a trusted graph-format Deposit 1.x pickle before URL normalization."""

import argparse
import json
import math
import shutil
import sys
from collections import Counter
from datetime import date, datetime, time
from pathlib import Path
from tempfile import mkdtemp
from time import perf_counter
from urllib.request import urlopen

from deposit import DDateTime, DGeometry, DResource, Store
from deposit.datasource.pickle import Pickle
from deposit.store.ddict import DDict
from deposit.utils.fnc_files import as_url, get_updated_local_url, is_local_url, url_to_path


SCALAR_TYPES = {str: "String", bool: "Boolean", int: "Integer", float: "Float"}


def geometry(wkt):
    srids = {"SRID": None, "VERT_SRID": None}
    while wkt.startswith(("SRID=", "VERT_SRID=")):
        prefix, wkt = wkt.split(";", 1)
        name, code = prefix.split("=", 1)
        srids[name] = None if int(code) == -1 else int(code)
    header, body = wkt.split("(", 1)
    header = header.strip().upper()
    has_z = header.endswith("Z")
    kind = {
        "POINT": "Point", "MULTIPOINT": "MultiPoint", "LINESTRING": "LineString",
        "MULTILINESTRING": "MultiLineString", "POLYGON": "Polygon", "MULTIPOLYGON": "MultiPolygon",
    }[header.removesuffix("Z").rstrip()]
    if has_z and not header.endswith(" Z"):
        wkt = f"{header[:-1]} Z({body}"
    return {
        "geometryType": kind, "wkt": wkt, "srid": srids["SRID"],
        "verticalSrid": srids["VERT_SRID"], "axisOrder": "xyz" if has_z else "xy",
        "dimensions": 3 if has_z else 2,
    }


def source_value(value):
    if value is None:
        return None, None
    scalar = SCALAR_TYPES.get(type(value))
    if scalar:
        return scalar, value
    if isinstance(value, DDateTime):
        value = value.value
    if isinstance(value, datetime):
        return ("LocalDateTime" if value.utcoffset() is None else "DateTime"), value.isoformat()
    if isinstance(value, time):
        return ("LocalTime" if value.utcoffset() is None else "Time"), value.isoformat()
    if isinstance(value, date):
        return "Date", value.isoformat()
    if isinstance(value, DGeometry):
        return "DGeometry", geometry(value.wkt)
    if isinstance(value, DDict):
        value = value.value
    if isinstance(value, dict) and all(isinstance(key, str) for key in value):
        return "DDict", {key: source_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return "List", [source_value(item) for item in value]
    raise TypeError(f"Unsupported legacy value type {type(value).__name__}")


def readable_file(path):
    try:
        with path.open("rb") as stream:
            stream.read(1)
        return path.resolve()
    except FileNotFoundError:
        return None


def local_resource(url, stored, folder):
    recorded = Path(url_to_path(url))
    if not stored:
        return readable_file(recorded)
    if recorded.parent.parent.resolve() == folder.resolve():
        found = readable_file(recorded)
        if found is not None:
            return found
    relocated = get_updated_local_url(url, str(folder))
    if relocated:
        return readable_file(Path(url_to_path(relocated)))

    # The legacy helper uses isfile(), which can hide permission or stat errors.
    # Open its relocation candidates before concluding the content is absent.
    for subfolder in folder.iterdir():
        if subfolder.name.isdigit():
            found = readable_file(subfolder / recorded.name)
            if found is not None:
                return found
    return None


def extract(store, pickle_path, output, *, download_timeout=None):
    class_edges = [
        (source, target, label) for source, target, label in store.G.iter_class_relations()
        if not label.startswith("~")
    ]
    classes = store.get_classes(ordered=True)
    declarations = {
        cls.name: dict((field.name, field.order) for field in cls.get_descriptors(ordered=True))
        for cls in classes
    }
    descriptor_classes = {field for fields in declarations.values() for field in fields}
    domains = {endpoint for source, target, _ in class_edges for endpoint in (source, target)}
    ignored = Counter()
    for cls in classes:
        children = cls.get_subclasses()
        if children:
            domains.add(cls.name)
            domains.update(child.name for child in children)
            ignored["subclass relationships"] += len(children)
    ignored["saved queries"] = len(store.get_saved_queries())
    ignored["user tools"] = len(store.get_user_tools())

    folder = Path(store.get_folder())
    objects = []
    omissions = []
    resources = {}
    counts = Counter()
    staging = None
    try:
        for obj in store.G.iter_objects_data():
            memberships = obj.get_class_names(ordered=True)
            domains.update(memberships)
            ignored["extra class memberships"] += max(0, len(memberships) - 1)
            ignored["descriptor locations"] += len(obj._locations)
            values = {}
            for name in obj.get_descriptor_names():
                descriptor_classes.add(name)
                value = obj.get_descriptor(name)
                try:
                    if not isinstance(value, DResource):
                        kind, payload = source_value(value)
                        values[name] = (kind, payload)
                        counts[kind] += 1
                        continue

                    if not value.url or not value.filename:
                        raise ValueError("Resource is missing its location or filename")
                    url = as_url(value.url)
                    key = (url, value.is_stored)
                    if key not in resources:
                        if is_local_url(url):
                            resources[key] = local_resource(url, value.is_stored, folder)
                        else:
                            if staging is None:
                                staging = Path(mkdtemp(prefix="legacy-resources-", dir=output.parent))
                            path = staging / str(len(resources))
                            with urlopen(url, timeout=download_timeout) as stream, path.open("xb") as target:
                                shutil.copyfileobj(stream, target)
                            resources[key] = path
                    path = resources[key]
                    if path is None:
                        omission = (obj.id, name, value.url, value.filename)
                        omissions.append(omission)
                        print(f"Omitted missing resource {omission!r}", flush=True)
                    else:
                        values[name] = ("DResource", (str(path), value.filename))
                        counts["DResource"] += 1
                except (OSError, ValueError, TypeError, KeyError) as exc:
                    raise ValueError(f"Object {obj.id}, descriptor {name!r}: {exc}") from exc
            objects.append((obj.id, memberships[0] if memberships else None, values))

        domain_classes = [
            (cls.name, cls.order, declarations[cls.name]) for cls in classes
            if cls.name in domains or declarations[cls.name] or cls.name not in descriptor_classes
        ]
        edges = [
            (source, target, label, store.G.get_object_relation_weight(source, target, label))
            for source, target, label in store.G.iter_object_relations() if not label.startswith("~")
        ]
        resource_bytes = sum(path.stat().st_size for path in set(resources.values()) if path is not None)
        data = {
            "source": str(pickle_path), "classes": domain_classes, "objects": objects,
            "classRelationships": class_edges, "relationships": edges, "omissions": omissions,
            "descriptorOrder": {cls.name: cls.order for cls in classes if cls.name in descriptor_classes},
        }
        with output.open("x", encoding="utf-8") as stream:
            try:
                json.dump(data, stream, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
                stream.flush()
            except BaseException:
                stream.close()
                output.unlink()
                raise
    except BaseException:
        if staging is not None:
            shutil.rmtree(staging)
        raise

    for feature, count in ignored.items():
        if count:
            print(f"Ignored {feature}: {count}")
    print(f"Extracted {len(domain_classes)} classes, {len(objects)} objects, "
          f"{len(class_edges)} class edges, {len(edges)} object edges, "
          f"{counts['DGeometry']} geometries and {counts['DResource']} file references "
          f"({resource_bytes} bytes across distinct paths), {len(omissions)} missing")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("pickle", type=Path)
    parser.add_argument("output", type=Path, help="New intermediate JSON file")
    parser.add_argument("--download-timeout", type=float, help="Remote resource socket timeout in seconds")
    args = parser.parse_args()
    if args.download_timeout is not None and (not math.isfinite(args.download_timeout) or args.download_timeout <= 0):
        parser.error("--download-timeout must be a positive finite number")
    started = perf_counter()
    try:
        path = args.pickle.resolve(strict=True)
        reader = Pickle()
        reader.set_path(str(path))
        store = Store(keep_temp=True)
        if not reader.data_to_store(reader.load_data(str(path)), store, str(path)):
            raise ValueError("The native legacy reader did not restore the graph")
        store.set_datasource(reader)
        extract(store, path, args.output.resolve(), download_timeout=args.download_timeout)
    except Exception as exc:
        sys.exit(f"Extraction failed: {exc}")
    print(f"Extraction: {perf_counter() - started:.3f} s")


if __name__ == "__main__":
    main()
