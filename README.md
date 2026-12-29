# STNKDE Tools

**Explore where traffic collisions cluster along city streets and how those patterns change over time.** Compare morning and afternoon hotspots, inspect the collision count on a street segment, or follow the same streets through 13 years of New York City crash data.

![Six maps of the Manhattan approach to the Queensboro Bridge at 08:00, 09:00, 10:00, 15:00, 16:00 and 17:00. Several streets near the approach turn orange and red in the afternoon.](docs/images/queensboro-hours.png)

*The Manhattan approach to the Queensboro Bridge, July 2012 through April 2017. All six maps use the same color scale. Warmer colors indicate a higher concentration of recorded collisions.*

## Why measure distance along roads?

Two streets can be 20 metres apart on a map and several hundred metres apart by road. A heatmap based on straight-line distance can make a cluster on one street appear to extend onto the other.

**Spatial-temporal network kernel density estimation (STNKDE)** gives more weight to collisions that are closer by road and closer in time. The bandwidth sets how far each collision's influence extends. With a 100 m spatial bandwidth, a collision 300 m away by road contributes nothing to the estimate. With a two-hour temporal bandwidth, a collision at 23:00 still contributes to the midnight estimate on the same street.

This makes it possible to follow a hotspot along connected streets and see when it appears. The maps show concentrations of recorded collisions. Estimating risk per trip would also require traffic volumes.

## Get started

Both interactive reports include their data and JavaScript. To explore them, you only need Python 3 and a browser with WebGL support. From the repository root, start a local server and leave it running.

```sh
python3 -m http.server 8878 --bind 127.0.0.1
```

Open the [Queensboro explorer](http://127.0.0.1:8878/revisit/explorer.html#maps). It starts with injury crashes in 2013 and 2025 side by side. Click a colored road to compare its observed count with its estimated intensity. Switch **View** to **Change map** to see where intensity rose or fell.

To see all 13 years together, choose **Compare space-time cube styles**, set **Coverage** to **Full smoothed field** and **Display cutoff** to **10% of scale**. Drag to rotate and scroll to zoom.

![Two views of injury crashes near the Queensboro Bridge from 2013 to 2025. The left stacks colored strips along each street. The right stacks a map for each year.](docs/images/queensboro-years.png)

*Read from 2013 at the bottom to 2025 at the top. Follow one road vertically on the left, or compare whole years on the right. Color shows estimated intensity per 100 observed calendar days.*

For the six maps at the top, open the [Manhattan report](http://127.0.0.1:8878/reproduction/report.html), select **Full smoothed field**, set **Display cutoff** to **None** and scroll to **Hourly snapshots**. Press `Ctrl+C` in the terminal to stop the server.

## Architecture

The Python pipeline builds the road network once. The browser reuses the resulting distances and collision counts so you can change the smoothing settings without querying a database.

| Stage | How it works |
| --- | --- |
| [Prepare the network](reproduction/pipeline.py) | PostGIS splits roads at junctions and divides them into segments up to 50 m long, called *lixels*. Each located collision is assigned to its nearest segment if it falls within 100 m. |
| [Find connected segments](reproduction/network.py) | SciPy computes shortest paths between segment midpoints up to 100 m apart. A sparse matrix stores reachable pairs. pgRouting checks a sample of the distances. |
| [Estimate density](reproduction/estimator.py) | NumPy and SciPy combine counts with spatial and temporal weights. A segment with zero recorded collisions can have positive density from nearby observations. |
| [Explore the results](revisit/site/compute-field.mjs) | The Queensboro explorer recalculates density in JavaScript from aggregated counts and cached distances. Canvas draws the maps and Three.js renders the cubes. |

The road model treats crossings as junctions, so it can connect roads that pass over or under each other. See the [network and data notes](reproduction/README.md) for details.

## Local development

Run the following commands from the repository root. To edit the explorer, use Node.js 24 and npm.

```sh
npm --prefix revisit/site ci
npm --prefix revisit/site run dev
```

Open [the development server](http://127.0.0.1:5178/#maps) to see changes as you edit. For the Manhattan report, replace `revisit/site` with `reproduction/site` in both commands and open [port 5177](http://127.0.0.1:5177/).

## Run the tests

Use Python 3.13 and Node.js 24. These commands use a macOS or Linux shell.

```sh
python3.13 -m venv .venv
.venv/bin/python -m pip install -r reproduction/requirements.lock.txt
.venv/bin/python -m unittest discover -v
node --test tests/*.test.mjs
```

The [tests](tests/) cover network routing, smoothing across midnight, disconnected streets and agreement between the browser and Python calculations. The suite skips the live database test until you set `STNKDE_TEST_DSN`.

### Run the database integration test

With Docker running and Docker Compose installed, start the PostGIS and pgRouting service on port 55437. If that service is already running, skip the first command.

```sh
docker compose -f reproduction/compose.yaml up -d --wait
export STNKDE_TEST_DSN='host=127.0.0.1 port=55437 dbname=stnkde user=postgres password=stnkde-local-only'
.venv/bin/python -m unittest tests.test_integration.DatabaseTests -v
```

The test creates a temporary schema, imports a small road network, assigns collisions, checks routes and densities, then rolls back its transaction.

## Rebuild the analysis

With the Python environment and database above, run the following command to rebuild the Manhattan report from the bundled data.

```sh
.venv/bin/python reproduction/run_reproduction.py --build
```

The pipeline saves the network in the `repro` schema, verifies the collision counts, regenerates the figures and writes `reproduction/report.html`. Set `STNKDE_DSN` to use a different analysis database. The [Queensboro rebuild guide](revisit/README.md#rebuild) explains how to reuse that network for the 2013–2025 explorer.

If you started the database for this run, stop it with `docker compose -f reproduction/compose.yaml stop`. The data stays in the Docker volume for the next run.
