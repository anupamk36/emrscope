// The one filter row above the runs table: credentials, platform tabs and run filters.
import type { PlatformFilter } from "../types";

export const SINCE_OPTIONS = [
  { value: "1d", label: "Last 24 hours" },
  { value: "7d", label: "Last 7 days" },
  { value: "30d", label: "Last 30 days" },
];

const PLATFORMS: { value: PlatformFilter; label: string }[] = [
  { value: "all", label: "All" },
  { value: "provisioned", label: "Provisioned" },
  { value: "serverless", label: "Serverless" },
];

// Regions where EMR and EMR Serverless are commonly available.
const REGIONS = [
  "us-east-1", "us-east-2", "us-west-1", "us-west-2", "ca-central-1", "sa-east-1",
  "eu-central-1", "eu-central-2", "eu-west-1", "eu-west-2", "eu-west-3", "eu-north-1",
  "eu-south-1", "eu-south-2", "ap-south-1", "ap-northeast-1", "ap-northeast-2",
  "ap-northeast-3", "ap-southeast-1", "ap-southeast-2", "me-central-1",
];

/** Same shape the API accepts (app._REGION_RE); a partly typed region is not sent. */
export const REGION_RE = /^[a-z]{2}(-[a-z]+)+-\d+$/;

export interface FilterValues {
  profile: string;
  region: string;
  platform: PlatformFilter;
  since: string;
  name: string;
  state: string;
}

interface Props {
  values: FilterValues;
  profiles: string[];
  defaultRegion: string | null;
  states: string[];
  loading: boolean;
  onChange: (patch: Partial<FilterValues>) => void;
  onRefresh: () => void;
}

export default function RunFilters({
  values, profiles, defaultRegion, states, loading, onChange, onRefresh,
}: Props) {
  const regions = defaultRegion && !REGIONS.includes(defaultRegion)
    ? [defaultRegion, ...REGIONS] : REGIONS;
  const regionValid = values.region === "" || REGION_RE.test(values.region);
  return (
    <div className="filters">
      <div className="filter-row">
        <div className="field">
          <label htmlFor="filter-profile">Profile</label>
          <select id="filter-profile" value={values.profile}
            onChange={(e) => onChange({ profile: e.target.value })}>
            <option value="">Default credentials (environment)</option>
            {profiles.map((p) => <option key={p} value={p}>{p}</option>)}
          </select>
        </div>
        <div className="field">
          <label htmlFor="filter-region">Region</label>
          <input id="filter-region" list="region-options" placeholder="e.g. eu-central-1"
            value={values.region} aria-invalid={!regionValid}
            onChange={(e) => onChange({ region: e.target.value.trim() })} />
          <datalist id="region-options">
            {regions.map((r) => <option key={r} value={r} />)}
          </datalist>
        </div>
        <div className="field">
          <label htmlFor="filter-started">Started</label>
          <select id="filter-started" value={values.since}
            onChange={(e) => onChange({ since: e.target.value })}>
            {SINCE_OPTIONS.map((o) => <option key={o.value} value={o.value}>{o.label}</option>)}
          </select>
        </div>
        <div className="field">
          <label htmlFor="filter-name">Name</label>
          <input id="filter-name" type="search" placeholder="regular expression" value={values.name}
            onChange={(e) => onChange({ name: e.target.value })} />
        </div>
        <div className="field">
          <label htmlFor="filter-state">State</label>
          <select id="filter-state" value={values.state}
            onChange={(e) => onChange({ state: e.target.value })}>
            <option value="">All states</option>
            {states.map((s) => <option key={s} value={s}>{s}</option>)}
          </select>
        </div>
        <button type="button" onClick={onRefresh} disabled={loading}>Refresh</button>
      </div>
      {!regionValid && <p className="field-hint">Enter a full region name, for example eu-central-1.</p>}
      <div className="tabs" role="tablist" aria-label="Platform">
        {PLATFORMS.map((p) => (
          <button key={p.value} type="button" role="tab" aria-selected={values.platform === p.value}
            className={values.platform === p.value ? "tab tab-active" : "tab"}
            onClick={() => onChange({ platform: p.value })}>
            {p.label}
          </button>
        ))}
      </div>
    </div>
  );
}
