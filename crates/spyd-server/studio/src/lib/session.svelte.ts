import { api, setCredentials, setUnauthorizedHandler, type Catalog, type Session } from "$lib/api";

const TOKEN_KEY = "spyd_token";
const DATABASE_KEY = "spyd_database";

function read(storage: Storage, key: string): string {
  try {
    return storage.getItem(key) ?? "";
  } catch {
    return "";
  }
}

function write(storage: Storage, key: string, value: string | null): void {
  try {
    if (value === null) storage.removeItem(key);
    else storage.setItem(key, value);
  } catch {
    // Storage can be unavailable (private mode, blocked site data).
  }
}

class SessionStore {
  token = $state("");
  database = $state("");
  session = $state<Session | null>(null);
  catalog = $state<Catalog | null>(null);
  signOutMessage = $state("");
  restoring = $state(true);

  readonly signedIn = $derived(this.session !== null);

  constructor() {
    setUnauthorizedHandler((message) => void this.signOut(message));
  }

  /** Resume a session saved by a previous visit, if any. */
  async restore(): Promise<void> {
    const token = read(sessionStorage, TOKEN_KEY) || read(localStorage, TOKEN_KEY);
    const database = read(sessionStorage, DATABASE_KEY) || read(localStorage, DATABASE_KEY);
    try {
      if (token) await this.authenticate(token, database, Boolean(read(localStorage, TOKEN_KEY)));
    } catch {
      this.clearStorage();
    } finally {
      this.restoring = false;
    }
  }

  async signInWithPassword(
    username: string,
    password: string,
    database: string,
    remember: boolean,
  ): Promise<void> {
    const response = await api<{ token: string }>("/v1/auth/login", {
      body: { username, password },
      allowUnauthorized: true,
    });
    await this.authenticate(response.token, database, remember);
  }

  async authenticate(token: string, database: string, remember: boolean): Promise<void> {
    const session = await api<Session>("/v1/session", {
      token: token.trim(),
      database: database.trim(),
      allowUnauthorized: true,
    });
    this.token = token.trim();
    this.database = session.database;
    setCredentials({ token: this.token, database: this.database });
    write(sessionStorage, TOKEN_KEY, this.token);
    write(sessionStorage, DATABASE_KEY, this.database);
    write(localStorage, TOKEN_KEY, remember ? this.token : null);
    write(localStorage, DATABASE_KEY, remember ? this.database : null);
    this.session = session;
    this.signOutMessage = "";
    await this.refreshCatalog();
  }

  async switchDatabase(database: string): Promise<void> {
    if (database === this.database) return;
    setCredentials({ token: this.token, database });
    this.session = await api<Session>("/v1/session");
    this.database = this.session.database;
    write(sessionStorage, DATABASE_KEY, this.database);
    if (read(localStorage, DATABASE_KEY)) write(localStorage, DATABASE_KEY, this.database);
    await this.refreshCatalog();
  }

  async refreshCatalog(): Promise<void> {
    this.catalog = await api<Catalog>("/v1/catalog");
  }

  async signOut(message = ""): Promise<void> {
    const token = this.token;
    this.token = "";
    this.session = null;
    this.catalog = null;
    this.signOutMessage = message;
    setCredentials({ token: "", database: "" });
    this.clearStorage();
    if (token) {
      try {
        await fetch("/v1/auth/logout", {
          method: "POST",
          headers: { Authorization: `Bearer ${token}` },
        });
      } catch {
        // Best effort: the local session is already cleared.
      }
    }
  }

  private clearStorage(): void {
    write(sessionStorage, TOKEN_KEY, null);
    write(sessionStorage, DATABASE_KEY, null);
    write(localStorage, TOKEN_KEY, null);
    write(localStorage, DATABASE_KEY, null);
  }
}

export const auth = new SessionStore();
