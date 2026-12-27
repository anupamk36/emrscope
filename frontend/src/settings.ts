import { useEffect, useState } from "react";
import { getSettings, type Settings } from "./api";

const DEFAULTS: Settings = {
  ai_provider: null, source_owner: null, repo_template: "{name}", component_tag: "app_component", regions: [], fixture_regions: [],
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

const AI_NAMES = {
  copilot: { name: "Copilot", destination: "GitHub Copilot" },
  anthropic: { name: "Claude", destination: "Claude (Anthropic API)" },
};

/** Who receives run evidence. Generic until the server says, so consent text never names the wrong service. */
export function aiName(provider: Settings["ai_provider"]) {
  return provider === "copilot" || provider === "anthropic"
    ? AI_NAMES[provider] : { name: "AI", destination: "the configured AI provider" };
}
