export type ThemeChoice = "light" | "dark" | "system";

const KEY = "spyd_theme";

function stored(): ThemeChoice {
  try {
    const value = localStorage.getItem(KEY);
    if (value === "light" || value === "dark" || value === "system") return value;
  } catch {
    // Storage unavailable: fall back to the system preference.
  }
  return "system";
}

class Theme {
  choice = $state<ThemeChoice>(stored());
  private systemDark = $state(false);

  readonly resolved = $derived<"light" | "dark">(
    this.choice === "system" ? (this.systemDark ? "dark" : "light") : this.choice,
  );

  constructor() {
    const query = window.matchMedia("(prefers-color-scheme: dark)");
    this.systemDark = query.matches;
    query.addEventListener("change", (event) => (this.systemDark = event.matches));
    $effect.root(() => {
      $effect(() => {
        document.documentElement.classList.toggle("dark", this.resolved === "dark");
        document.documentElement.style.colorScheme = this.resolved;
      });
    });
  }

  set(choice: ThemeChoice): void {
    this.choice = choice;
    try {
      localStorage.setItem(KEY, choice);
    } catch {
      // Not persisted; the choice still applies for this visit.
    }
  }
}

export const theme = new Theme();
