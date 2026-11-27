// Hands a statement from one screen to the Query console ("Open in Query").

class Handoff {
  statement = $state<string | null>(null);

  send(statement: string): void {
    this.statement = statement;
  }

  take(): string | null {
    const value = this.statement;
    this.statement = null;
    return value;
  }
}

export const handoff = new Handoff();
