<script lang="ts">
  import { onDestroy, onMount } from "svelte";
  import {
    Chart,
    BarController,
    BarElement,
    LineController,
    LineElement,
    PointElement,
    DoughnutController,
    ArcElement,
    CategoryScale,
    LinearScale,
    Filler,
    Tooltip,
    Legend,
    type ChartConfiguration,
    type ChartType,
  } from "chart.js";
  import { theme } from "$lib/theme.svelte";

  Chart.register(
    BarController,
    BarElement,
    LineController,
    LineElement,
    PointElement,
    DoughnutController,
    ArcElement,
    CategoryScale,
    LinearScale,
    Filler,
    Tooltip,
    Legend,
  );

  export interface Series {
    label: string;
    data: number[];
    /** A theme token such as "chart-1" or "tone-sage". */
    color: string;
  }

  let {
    type = "bar",
    labels,
    series,
    height = 200,
    stacked = false,
    unit = "",
    legend = false,
    label,
  }: {
    type?: "bar" | "line" | "doughnut";
    labels: string[];
    series: Series[];
    height?: number;
    stacked?: boolean;
    /** Appended to axis ticks and tooltips. */
    unit?: string;
    legend?: boolean;
    /** Accessible description of what the chart shows. */
    label: string;
  } = $props();

  let canvas: HTMLCanvasElement;
  let chart: Chart | null = null;

  function token(name: string): string {
    return getComputedStyle(document.documentElement).getPropertyValue(`--${name}`).trim();
  }

  /** Theme tokens are hex colours; canvas needs an explicit alpha. */
  function alpha(color: string, amount: number): string {
    const hex = /^#([0-9a-f]{6})$/i.exec(color)?.[1];
    if (!hex) return color;
    const value = Number.parseInt(hex, 16);
    return `rgba(${(value >> 16) & 255}, ${(value >> 8) & 255}, ${value & 255}, ${amount})`;
  }

  function config(): ChartConfiguration {
    const text = token("muted-foreground");
    const grid = token("border");
    const fontFamily = getComputedStyle(document.body).fontFamily;
    const isDoughnut = type === "doughnut";
    return {
      type: type as ChartType,
      data: {
        labels,
        datasets: series.map((entry) => {
          const color = token(entry.color);
          return {
            label: entry.label,
            data: entry.data,
            borderColor: isDoughnut ? token("card") : color,
            backgroundColor: isDoughnut
              ? series.length === 1
                ? labels.map((_, index) => token(`chart-${(index % 5) + 1}`))
                : color
              : type === "line"
                ? alpha(color, 0.12)
                : alpha(color, 0.8),
            borderWidth: type === "line" ? 2 : isDoughnut ? 2 : 0,
            borderRadius: type === "bar" ? 4 : 0,
            fill: type === "line",
            tension: 0.35,
            pointRadius: 0,
            pointHoverRadius: 4,
            maxBarThickness: 36,
          };
        }),
      },
      options: {
        responsive: true,
        maintainAspectRatio: false,
        animation: { duration: 250 },
        interaction: { mode: "index", intersect: false },
        font: { family: fontFamily },
        plugins: {
          legend: {
            display: legend || isDoughnut,
            position: isDoughnut ? "right" : "bottom",
            labels: {
              color: text,
              boxWidth: 8,
              boxHeight: 8,
              usePointStyle: true,
              font: { size: 11 },
            },
          },
          tooltip: {
            backgroundColor: token("popover"),
            titleColor: token("foreground"),
            bodyColor: token("foreground"),
            borderColor: grid,
            borderWidth: 1,
            padding: 10,
            cornerRadius: 8,
            boxPadding: 4,
            callbacks: {
              label: (item) =>
                ` ${item.dataset.label}: ${item.formattedValue}${unit ? ` ${unit}` : ""}`,
            },
          },
        },
        scales: isDoughnut
          ? {}
          : {
              x: {
                stacked,
                grid: { display: false },
                border: { color: grid },
                ticks: { color: text, font: { size: 11 }, maxRotation: 0, autoSkipPadding: 12 },
              },
              y: {
                stacked,
                beginAtZero: true,
                grid: { color: grid },
                border: { display: false },
                ticks: {
                  color: text,
                  font: { size: 11 },
                  maxTicksLimit: 5,
                  callback: (value) => `${value}${unit ? ` ${unit}` : ""}`,
                },
              },
            },
      },
    } as ChartConfiguration;
  }

  onMount(() => {
    chart = new Chart(canvas, config());
  });

  // Rebuild when the data, the type, or the theme changes.
  $effect(() => {
    void labels;
    void series;
    void type;
    void theme.resolved;
    if (!chart) return;
    chart.destroy();
    chart = new Chart(canvas, config());
  });

  onDestroy(() => chart?.destroy());
</script>

<div class="relative w-full" style:height={`${height}px`} role="img" aria-label={label}>
  <canvas bind:this={canvas} aria-hidden="true"></canvas>
</div>
