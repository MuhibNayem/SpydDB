// Small numeric helpers shared by the SVG charts.

/** A rounded axis maximum and evenly spaced ticks from zero. */
export function niceScale(max: number, count = 4): { max: number; ticks: number[] } {
  if (!(max > 0)) return { max: 1, ticks: [0, 1] };
  const raw = max / count;
  const magnitude = 10 ** Math.floor(Math.log10(raw));
  const residual = raw / magnitude;
  const nice =
    residual <= 1 ? 1 : residual <= 2 ? 2 : residual <= 2.5 ? 2.5 : residual <= 5 ? 5 : 10;
  const stepSize = nice * magnitude;
  const top = Math.ceil(max / stepSize) * stepSize;
  const ticks: number[] = [];
  for (let v = 0; v <= top + stepSize / 2; v += stepSize) ticks.push(Number(v.toPrecision(10)));
  return { max: top, ticks };
}

type Point = readonly [number, number] | null;

/**
 * Monotone cubic path through the points (no overshoot, so latency never
 * dips below zero between samples). Null points break the line. With
 * `baseline`, each run is closed down to that y to form an area.
 */
export function smoothPath(points: Point[], baseline?: number): string {
  const runs: (readonly [number, number])[][] = [];
  let current: (readonly [number, number])[] = [];
  for (const p of points) {
    if (p) current.push(p);
    else if (current.length) {
      runs.push(current);
      current = [];
    }
  }
  if (current.length) runs.push(current);

  let d = "";
  for (const run of runs) {
    if (run.length === 1) {
      const [px, py] = run[0]!;
      d += baseline === undefined ? `M${px - 1.5},${py}L${px + 1.5},${py}` : "";
      continue;
    }
    const n = run.length;
    const dx: number[] = [];
    const slope: number[] = [];
    for (let i = 0; i < n - 1; i += 1) {
      dx[i] = run[i + 1]![0] - run[i]![0];
      slope[i] = (run[i + 1]![1] - run[i]![1]) / (dx[i] || 1);
    }
    const tangent: number[] = [slope[0]!];
    for (let i = 1; i < n - 1; i += 1) {
      const a = slope[i - 1]!;
      const b = slope[i]!;
      tangent[i] =
        a * b <= 0
          ? 0
          : (3 * (dx[i - 1]! + dx[i]!)) /
            ((2 * dx[i]! + dx[i - 1]!) / a + (dx[i]! + 2 * dx[i - 1]!) / b);
    }
    tangent[n - 1] = slope[n - 2]!;

    let seg = `M${run[0]![0]},${run[0]![1]}`;
    for (let i = 0; i < n - 1; i += 1) {
      const [x0, y0] = run[i]!;
      const [x1, y1] = run[i + 1]!;
      const h = dx[i]! / 3;
      seg += `C${x0 + h},${y0 + tangent[i]! * h} ${x1 - h},${y1 - tangent[i + 1]! * h} ${x1},${y1}`;
    }
    if (baseline !== undefined) {
      seg += `L${run[n - 1]![0]},${baseline}L${run[0]![0]},${baseline}Z`;
    }
    d += seg;
  }
  return d;
}
