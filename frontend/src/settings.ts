import { useEffect, useState } from "react";
import { getSettings, type Settings } from "./api";

const DEFAULTS: Settings = {
  source_owner: null, repo_template: "{name}", component_tag: "app_component", regions: [], fixture_regions: [],
};

/** Server-side configuration. The defaults apply until it loads, or if it cannot be read. */
export function useSettings(): Settings {
  const [settings, setSettings] = useState(DEFAULTS);
  useEffect(() => {
    let live = true;
    Promise.resolve().then(getSettings).then(value => { if (live && value) setSettings(value); }).catch(() => {});
    return () => { live = false; };
  }, []);
  return settings;
}
