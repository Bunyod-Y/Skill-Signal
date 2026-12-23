# SkillSignal v2

This is a local alternative to the Streamlit app in [../app](../app). FastAPI serves the Vite build and a read-only API from one origin. The product has five routes, with deep links for filters and pagination. No deployment, permission change or pipeline run is part of this workflow.

[Open the local screenshot gallery](review.html) after running the browser tests. Captures are ignored by Git and stay local.

## VS Code setup

Run these commands in PowerShell from the repository root. Use Node 22.12+ or 24 and Python 3.11. The examples use uv and invoke the pinned pnpm version through npx so no global pnpm installation is necessary.

~~~powershell
Set-Location app_v2
uv venv --python 3.11
uv pip install -r requirements-dev.txt
npx --yes pnpm@10.34.10 install --frozen-lockfile
npm run build
~~~

Alternatively, create the environment with `py -3.11 -m venv .venv` and install with `.venv\Scripts\python -m pip install -r requirements-dev.txt`. Select the app_v2 virtual environment as your VS Code interpreter.

### Preview the production build locally

~~~powershell
$env:SKILLSIGNAL_DEMO = '1'
.venv\Scripts\python server.py
~~~

Open [the local preview](http://127.0.0.1:8000). Stop it with Ctrl+C. Only one server can use this port at a time. Rebuild after editing the frontend.

### Develop with hot reload

Keep the API running on port 8000. In a second terminal from app_v2 run `npm run dev`. Open [Vite](http://127.0.0.1:5173). Vite proxies /api to FastAPI. For Python auto-reload, replace the backend command above with `.venv\Scripts\python -m uvicorn server:app --reload --reload-dir . --reload-exclude .venv`. Refresh the browser after restarting the backend.

### Read published data

For an authorized local SDK session, close the demo server, then run the following from app_v2. The warehouse path matches the fallback app. The SDK resolves the current Databricks identity. Credentials belong only in the SDK environment, never in Vite variables, URLs, or source files.

~~~powershell
Remove-Item Env:SKILLSIGNAL_DEMO -ErrorAction SilentlyContinue
$env:DATABRICKS_HTTP_PATH = '/sql/1.0/warehouses/b1f137be511490e8'
.venv\Scripts\python server.py
~~~

A missing connection or unpublished snapshot returns a sanitized 503. Only an explicit local `SKILLSIGNAL_DEMO=1` loads fixtures. Either Databricks App environment marker disables demo mode. The release package omits fixtures entirely. Example records use fictional names, no job links or salary amounts and a visible demo label. Selected totals follow [the historical validation sample](../docs/data-contracts.md#9-phase-6-additions-silver-implementation-2026-12-22), but dates, locations and co-occurrence in the demonstration are illustrative.

## Checks

~~~powershell
npm run typecheck
npm run lint
npm run build
.venv\Scripts\python -m pytest -q tests
# With the demo server on port 8000 and Chrome installed
npm test
~~~

Browser checks use Playwright and Chrome by default. For bundled Chromium, run `npx playwright install chromium` and set `$env:BROWSER_CHANNEL = 'chromium'`. Tests refuse to capture data unless the backend reports demo mode. They produce full-page PNGs for five pages at 1920×1080, 1440×900, 1366×768, 1024×768, 768×1024, 390×844 and 375×812, plus drawer and filter views. The gallery reads the captures directly from screenshots/.

For the optional Spark suite, point JAVA_HOME to a Java 17 or 21 distribution with the incubator vector module. Run the following in the virtual environment. This test uses only local temporary SQL views.

~~~powershell
uv pip install pyspark==4.0.1
.venv\Scripts\python tests/spark_local.py
~~~

The harness runs unmodified APP-A, APP-C and APP-D functions from the repository and checks v2 SQL with named parameters against synthetic rows. The original APP-B and APP-E require real registry data. APP-F needs the warehouse, Streamlit and the actual connector path. These three groups remain workspace checks. The pipeline suites require a configured isolated Unity Catalog test schema.

## Design and data contracts

- React 19, strict TypeScript, Tailwind v4 tokens, local Inter, Lucide, Devicon and Simple Icons. The custom components use Radix primitives directly for dialogs and selectors. Recharts renders publication trends and distributions. Accessible links render the horizontal ranking bars. TanStack Table renders source coverage. Motion respects reduced motion.
- The UI requests /api/snapshot once per browser load. The server resolves the current published pointer and issues an opaque one-hour handle. All other endpoints require that handle in X-Snapshot. A restart, eviction or expired handle returns 409 and asks for a refresh. Use a single process and replica. TanStack Query caches by handle and route. The bounded server cache uses SQL and bound values, including snapshot ID, for five minutes. A new browser load resolves the pointer again.
- GET endpoints include /api/summary, /api/analytics, /api/jobs, /api/cities, /api/salaries, /api/limitations and /api/comparison. The v2 runtime bundles the [Gold query builders](gold_queries.py) it uses from the [MVP](../app/queries.py), with additional fixed SQL for grouped counts, literal substring search, deterministic sorting, and verified benchmarks. Browser input cannot specify SQL, a table, or a snapshot ID. Job results default to 15 with a maximum of 50 per request.
- Each explorer row represents one distinct observed posting. Employer totals count distinct normalized names across sources. Demand divides mentions by all observed postings in the snapshot or dimension, including unmatched postings. Role and country selectors count the intersection from aggregate groups. Top skills remain snapshot-wide. Display names and categories follow the dictionary seed in [01_infrastructure_setup.sql](../sql/01_infrastructure_setup.sql). New keys fall back to Other until mapped.
- Disclosure and prediction counts include classified ranges. Comparisons group only disclosed, valid, verified amounts by currency, pay period, country and role. Invalid ranges stay flagged, with amounts hidden. A source posting can expire. No source descriptions, raw payloads, or company artwork are synthesized for the production interface.

## Databricks Apps assessment

The [Apps runtime](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/system-env) provides Python 3.11 and DATABRICKS_APP_PORT. The [app.yaml command](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/app-runtime) starts one Python server bound to that port. The staged package contains precompiled static assets and [Python requirements](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/dependencies). No Node build or external CDN is needed in the workspace.

The SDK uses [app authorization](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/auth) for the existing shared read-only data access. The [forwarded username](https://docs.databricks.com/aws/en/dev-tools/databricks-apps/http-headers) supplies only display initials. No permission management is included. The current [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations) allow one 2X-Small warehouse and up to three apps. Apps stop after up to 24 hours. Quotas and restricted outbound access can affect availability and dependency installation. Workspace execution and package installation still need validation.

## Migration and rollback

1. Build and test locally, then run `.venv\Scripts\python stage.py`. It prints a fresh local release folder containing app.yaml, the production requirements, server.py, gold.py, gold_queries.py and dist/. It performs no upload.
2. After explicit deployment approval, record the existing private app's active deployment and source path. Verify its warehouse and Gold read grants against [runbook section 9](../docs/runbook.md). Use the staged directory as a separate workspace source path. Preserve the original app/ source and the app identity.
3. Use the existing app's deployment workflow only after approval. Verify private access, the published snapshot, current counts, sample caveats, filters, link attribution and salary gates against the same published pointer. No schema, source, grant or job changes are needed.
4. If any smoke test fails, use the previous deployment or redeploy the untouched Streamlit source to that same app. Check all five pages and the published pointer again. Local rollback only requires stopping v2 and starting the existing Streamlit app from app/.

## Complete source file inventory

All are new under app_v2/. No pre-existing repository file was modified.

~~~text
.gitignore
README.md
app.yaml
eslint.config.js
fixtures.py
gold.py
gold_queries.py
index.html
package.json
pnpm-lock.yaml
public/brand.svg
public/layers.svg
requirements-dev.txt
requirements.txt
review.html
server.py
src/Charts.tsx
src/Jobs.tsx
src/Methodology.tsx
src/Overview.tsx
src/Rankings.tsx
src/Salaries.tsx
src/Skills.tsx
src/data.ts
src/main.tsx
src/style.css
src/ui.tsx
stage.py
tests/browser.mjs
tests/spark_local.py
tests/test_api.py
tsconfig.json
vite.config.ts
~~~

Generated local dependencies, caches, screenshots, dist/ and release/ are excluded from source control.
