# Migrate a Deposit 1.x pickle

Use the Deposit 1.6.64 environment for extraction and the Python 3.14
`deposit-python` environment for import. Both packages import as `deposit`.
Run each command with the interpreter and import path for that environment.
Open only pickle files you trust. Pickle deserialization can execute code.

Run these commands from a disposable working directory. Here
`$legacyPython` and `$python314` are the paths to the two interpreters.
`$scripts` is the absolute path to this directory, and `$samples` is the
absolute path to the supplied `sample_data` directory. When using source
checkouts, set `PYTHONPATH` to the corresponding checkout's `src` directory
before running each interpreter.

```powershell
& $legacyPython -B "$scripts/extract.py" "$samples/LAP_test_small/lap_test_small.pickle" ./small.json
& $legacyPython -B "$scripts/extract.py" "$samples/LAP_test_large/lap_test_large.pickle" ./large.json
```

Keep the original files and any `legacy-resources-*` directories created
alongside the intermediate JSON available through verification. The JSON
references local files by absolute path. Linked remote content is copied to
that working directory when a descriptor references it.

Use a Deposit Server 2.0.1 source build with the exchange index write
reservation fix (server commit `13b8150`) and an enabled Deposit account.
Create a fresh disposable Namespace for each import with the
documented `deposit.create.namespace` procedure using your Deposit session token.

```cypher
CALL deposit.create.namespace('LAP migration small', {historyMode: 'disabled'}, $token)
YIELD node RETURN node.id AS id;
```

Set `$smallNamespaceId` and `$largeNamespaceId` to the resulting Namespace
UUIDs. The importer prompts for the Neo4j and Deposit passwords. For unattended
runs, set `DEPOSIT_BOLT_PASSWORD` and `DEPOSIT_PASSWORD` in the process environment.

```powershell
& $python314 -B "$scripts/import.py" ./small.json --uri $boltUri --bolt-user $boltUser --deposit-user $depositUser --namespace $smallNamespaceId
& $python314 -B "$scripts/import.py" ./large.json --uri $boltUri --bolt-user $boltUser --deposit-user $depositUser --namespace $largeNamespaceId
```

Use `--database` when the selected Neo4j database differs from `neo4j`.
Success means the import was committed and its exported graph and file bytes
matched the source after the conversions below. The scripts report timings,
counts, omitted resources, and the Namespace and import operation IDs. If
verification fails after a committed apply, the Namespace remains available
for inspection. Verification downloads the native export to a temporary file.
Allow temporary space for the exported graph and file contents.

The extractor reports ignored subclass links, extra class memberships,
descriptor locations, saved queries, and user tools. For multiple memberships,
it uses the first direct class in legacy class order. Confirmed missing files
omit only their descriptor values. The supplied large LAP dataset has three
scoped assignments to `Sample`, and `Photo.Angle` is converted to Float.

LAP stored profile outlines, arcs, breaks, inflections, measurements, details,
and photo masks using the Polygon type. Their approved descriptors import as
LineStrings with every original vertex in order. Photo masks carry a clipping
boundary, and filled details retain their original fill and dash descriptors.
Paths whose vertices all coincide are omitted with a warning that identifies
the source object and descriptor. Open `Sample.Geometry` polygons retain
their type and gain a final vertex equal to the first. Points and other
polygons keep their original representation.
