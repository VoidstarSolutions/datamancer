/** Joins the class names that are set; CSS module lookups may be undefined. */
export function cx(...names: (string | false | undefined)[]): string {
  return names
    .filter((n): n is string => typeof n === "string" && n !== "")
    .join(" ");
}
