// SU-1 (b) (api 1.206): the default asking group's words, in their own module so DefaultAskingGroupField.tsx exports only
// its component (react-refresh) and a test reads the same strings the screen shows.
import type { DefaultAskingGroupSetting } from "@/types"

/** Where the default came from, in words (the source; the setter's name is added for "app"). */
export const DEFAULT_GROUP_SOURCE_WORDS: Record<DefaultAskingGroupSetting["source"], string> = {
  app: "Set here",
  app_yaml: "From app.yaml at install",
  installer: "Set by the installer",
  none: "Not set",
}

export const DEFAULT_GROUP_NONE_TEXT = "No default group: a run names the group it asks as."
export const DEFAULT_GROUP_INTRO_TEXT =
  "The group a run asks as when it names none and has no last-used one. Only a workspace admin changes it."

/** The source line: "Set here by <person>" for a change made in the app; the other sources as their words. */
export function defaultGroupSourceText(setting: DefaultAskingGroupSetting): string {
  if (setting.source === "app" && setting.set_by) return `${DEFAULT_GROUP_SOURCE_WORDS.app} by ${setting.set_by}`
  return DEFAULT_GROUP_SOURCE_WORDS[setting.source]
}
