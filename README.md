# Demo Cluster Site

Double-click `start-demo-cluster-site.command` on macOS, then use the browser form that opens at `http://127.0.0.1:8765`.

If another application is already using port `8765`, the site starts on the next free port instead and the browser opens on that port; the terminal prints the address in use. Running the launcher again replaces a previous Demo Cluster Site server. To start the server by hand, run `python3 server.py` (add `--open` to open the browser, or `--port 9000` to prefer a different port).

If macOS prevents the downloaded executable from opening, run this command from the project directory before launching it:

```sh
xattr -d com.apple.quarantine start-demo-cluster-site.command
```

The first cluster creation installs the required tooling through Homebrew (`node`, `mongosh`), npm (`m`), and an isolated Python virtual environment (`mlaunch`). Homebrew itself must already be installed.

All mlaunch files are stored in `~/.demo-cluster-site/data`. Creating a new cluster replaces only that directory and its MongoDB processes; it does not modify other MongoDB processes or data directories. Clusters use port `27017` when available, otherwise the first available contiguous local port range and display its connection string in the interface.

A cluster keeps running when the site server stops. When the server starts again it reconnects to that cluster, so restarting the site does not require creating the cluster again.

## Execution visualizer

The visualizer works on the cluster created in **Cluster lab**. While a cluster is running, **Run visualizer** executes the command on the cluster's `demo` database and builds every stage from what the server reports: the plan, index and counts from `explain("executionStats")`, the command's reply, and ticket and WiredTiger cache counters read before and after the command. Stages the server does not time, such as queuing and routing, are marked "not timed".

Commands run for real. `insertOne`, `updateMany`, `deleteMany`, `createIndex`, `dropIndex` and the other write commands change the data, which is what lets you run a slow query, create the suggested index, and run the query again to see the difference. Supported commands are `find`, `findOne`, `aggregate`, `countDocuments`, `distinct`, `insertOne`, `insertMany`, `updateOne`, `updateMany`, `replaceOne`, `deleteOne`, `deleteMany`, `findOneAndUpdate`, `findOneAndReplace`, `findOneAndDelete`, `createIndex`, `dropIndex`, `dropIndexes` and `getIndexes`. Use the shell in Cluster lab for anything else.

The visualizer queries whatever is in the cluster: sample data from cluster creation, collections added with **Add additional data**, or the mock data. **Add mock data** in the query console is optional and loads three collections into `demo`: `customers` (10,000 documents, no secondary index), `orders` (50,000, indexed on `customer` and `createdAt`) and `iot_metrics` (100,000, no secondary index). A collection that already holds documents is left as it is. The sidebar lists the collections that exist, with their document counts.

The visualizer also works with no cluster at all. **Run on** in the query console switches between **Live cluster** and **Simulation**. Simulation needs no cluster, sends nothing to a server and changes no data; its numbers are illustrative and the data source reads "Simulation". It is selected automatically when no cluster is running, and can be chosen while one is running to leave the cluster alone. **Load an example** fills the console with ready-made commands that work in Simulation, and on a live cluster after **Add mock data**.

The final stage of every run shows a **Summary of findings**: the outcome and time, the access path (index or collection scan, with keys and documents examined per result), the planner's choice, how the sort was done, routing, cache use, durability for writes, and a suggested next step such as the index to create. For a live run these are the server's values; for a simulated run the summary says the numbers are illustrative.

On a sharded cluster, ticket and cache counters are kept by each shard and are not available through mongos, so those values read "n/a". The cache counters are server-wide, so on a busy cluster they include other activity during the command.

After a cluster is ready, use **Add additional data** to populate a collection in the `demo` database. Choose the number of documents (1 to 1,000,000) and one of two sources; the load runs in the background and is limited to about 500 MB per run.

- **From field names**: provide comma-separated field names and an approximate size for each document in bytes. Documents are generated with those fields.
- **From an example document**: choose a file or paste one document (or an array of documents, or one document per line). JSON, Extended JSON, and shell output such as `ObjectId('...')` and `ISODate('...')` are accepted, up to 1 MB. Every generated document has the same fields and BSON types as the example, with varied values: numbers and dates stay near the example, emails become unique, digits inside text are randomized, and short single-word text such as `status: 'active'` is kept as is. An `_id` that is not an ObjectId or UUID is replaced by a new ObjectId so that generated documents stay unique.

Use **Create indexes from getIndexes()** to copy index definitions onto a collection in the `demo` database. Choose a file or paste what `db.collection.getIndexes()` printed in the source deployment, and name the target collection (it is created if it does not exist). Each index is created with its original name and options; the `_id` index is skipped, indexes that already exist are left alone, and any index MongoDB rejects is listed with its reason in the activity terminal.

Uploaded text is parsed as data and is never executed, so only values are accepted. If `mongosh` shortened the output to `[Object]` or `... more items`, print it in full with `EJSON.stringify(db.collection.getIndexes())` and upload that.
