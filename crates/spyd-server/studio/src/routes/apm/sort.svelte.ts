// Column sorting for the APM tables. Click a header to sort by it; click again
// to flip the direction. Missing values always sort last.

export class Sorter<K extends string> {
  key = $state<K>() as K;
  desc = $state(true);

  constructor(key: K, desc = true) {
    this.key = key;
    this.desc = desc;
  }

  toggle(key: K): void {
    if (this.key === key) this.desc = !this.desc;
    else {
      this.key = key;
      this.desc = true;
    }
  }

  apply<T>(rows: T[], value: (row: T, key: K) => number | string | null): T[] {
    const dir = this.desc ? -1 : 1;
    const key = this.key;
    return [...rows].sort((a, b) => {
      const va = value(a, key);
      const vb = value(b, key);
      if (va === null && vb === null) return 0;
      if (va === null) return 1;
      if (vb === null) return -1;
      if (typeof va === "string" || typeof vb === "string") {
        return String(va).localeCompare(String(vb)) * dir;
      }
      return (va - vb) * dir;
    });
  }
}
