import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const dashboardRoot = path.resolve(__dirname, '..');

const martsDir = process.env.MBTA_MARTS_DIR
  ? path.resolve(process.env.MBTA_MARTS_DIR)
  : path.resolve(dashboardRoot, '..', 'data', 'marts');

const requiredFiles = [
  'agg_route_hour_reliability/agg_route_hour_reliability.parquet',
  'dim_routes/dim_routes.parquet',
  'dim_stops/dim_stops.parquet',
  'fct_headways/fct_headways.parquet',
  'fct_schedule_adherence/fct_schedule_adherence.parquet',
  'fct_segment_speeds/fct_segment_speeds.parquet'
];

if (!fs.existsSync(martsDir)) {
  console.error(`ERROR: Marts directory does not exist: ${martsDir}`);
  process.exit(1);
}

for (const relPath of requiredFiles) {
  const fullPath = path.join(martsDir, relPath);
  let stat;
  try {
    stat = fs.statSync(fullPath);
  } catch (err) {
    console.error(`ERROR: Missing required mart file: ${fullPath}`);
    process.exit(1);
  }
  if (!stat.isFile() || stat.size <= 0) {
    console.error(`ERROR: Mart file is empty or not a regular file: ${fullPath}`);
    process.exit(1);
  }
}

const maxAgeEnv = (process.env.MBTA_MARTS_MAX_AGE_DAYS || '').trim();
if (maxAgeEnv !== '') {
  if (!/^\d+$/.test(maxAgeEnv)) {
    console.error(`ERROR: Invalid MBTA_MARTS_MAX_AGE_DAYS value: ${maxAgeEnv}`);
    process.exit(1);
  }
  const maxAgeDays = Number(maxAgeEnv);
  const manifestPath = path.join(martsDir, 'marts_manifest.json');
  let manifest;
  try {
    manifest = JSON.parse(fs.readFileSync(manifestPath, 'utf8'));
  } catch (err) {
    console.error(`ERROR: Missing or invalid marts_manifest.json at ${manifestPath}`);
    process.exit(1);
  }
  const maxServiceDate = manifest?.max_service_date;
  if (typeof maxServiceDate !== 'string' || !/^\d{4}-\d{2}-\d{2}$/.test(maxServiceDate)) {
    console.error(`ERROR: Invalid or missing max_service_date in ${manifestPath}`);
    process.exit(1);
  }
  const nowDateEnv = (process.env.MBTA_MARTS_NOW_DATE || '').trim();
  const nowDateStr = nowDateEnv || new Date().toISOString().slice(0, 10);
  if (!/^\d{4}-\d{2}-\d{2}$/.test(nowDateStr)) {
    console.error(`ERROR: Invalid MBTA_MARTS_NOW_DATE value: ${nowDateStr}`);
    process.exit(1);
  }
  const msPerDay = 86400000;
  const ageDays = Math.floor(
    (Date.parse(`${nowDateStr}T00:00:00Z`) - Date.parse(`${maxServiceDate}T00:00:00Z`)) / msPerDay
  );
  if (ageDays > maxAgeDays) {
    console.error(
      `ERROR: Marts are stale (max_service_date=${maxServiceDate}, age=${ageDays}d, max=${maxAgeDays}d)`
    );
    process.exit(1);
  }
}

const linkPath = process.env.MBTA_MARTS_LINK_PATH
  ? path.resolve(process.env.MBTA_MARTS_LINK_PATH)
  : path.join(dashboardRoot, '.marts');
try {
  const existing = fs.lstatSync(linkPath);
  if (!existing.isSymbolicLink()) {
    console.error(`ERROR: ${linkPath} exists and is not a symbolic link`);
    process.exit(1);
  }
} catch (err) {
  if (err.code !== 'ENOENT') {
    throw err;
  }
}

const tmpLinkPath = path.join(dashboardRoot, `.marts.tmp.${process.pid}`);
try {
  fs.rmSync(tmpLinkPath, { force: true });
  fs.symlinkSync(martsDir, tmpLinkPath);
  fs.renameSync(tmpLinkPath, linkPath);
} catch (err) {
  fs.rmSync(tmpLinkPath, { force: true });
  console.error(`ERROR: Failed to update symlink ${linkPath} -> ${martsDir}: ${err.message}`);
  process.exit(1);
}

console.log(`Verified 6 Parquet mart files in ${martsDir} and linked ${linkPath}`);
