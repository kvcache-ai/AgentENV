export function brandIcon(color?: string) {
  const fill = color || "currentColor"
  const style = color
    ? ""
    : "<style>svg{color:#5145bd}@media(prefers-color-scheme:dark){svg{color:#aeafff}}</style>"
  const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 24 24" width="24" height="24" fill="${fill}">${style}<path d="M1 21 9.6 3.9Q10.3 2.5 12 2.5H14.1L5.25 21Z M15.28 5.05 23 21H18.12L12.88 10.12Z"/><path d="M8.25 20.9 11.84 13.55 15.41 20.9Z" fill-opacity=".74"/></svg>`
  return "data:image/svg+xml," + encodeURIComponent(svg)
}

export const icons: Record<string, string> = {
  key: "M14 13a6 6 0 1 0-3-3L2 19v3h4v-3h3v-2z M17 7h.1",
  switch: "M3 7h17l-4-4M21 17H4l4 4",
  shield: "M12 2l9 4v6q-1 7-9 10-8-3-9-10V6zM8 12l3 3 5-6",
  teams: "M14 8a4 4 0 1 1-8 0 4 4 0 0 1 8 0 M2 21v-2a5 5 0 0 1 5-5h6a5 5 0 0 1 5 5v2 M17 5a4 4 0 0 1 0 7 M19 15q3 1 3 5",
  sun: "M16 12A4 4 0 1 1 8 12A4 4 0 1 1 16 12 M12 2V4 M12 20V22 M2 12H4 M20 12H22 M5 5L6.5 6.5 M17.5 17.5L19 19 M19 5L17.5 6.5 M6.5 17.5L5 19",
  moon: "M20 14A9 9 0 1 1 10 3A8 8 0 0 0 20 14Z",
  logs: "M3 3H21V21H3Z M7 8H17 M7 12H17 M7 16H14",
  pulse: "M2 12H7L10 4 14 20 17 12H22",
  back: "M20 12H4 M11 5L4 12 11 19",
  box: "M12 2L21 7V17L12 22 3 17V7Z M3 7L12 12 21 7 M12 12V22 M7.5 4.5L16.5 9.5",
  templates: "M3 3H10V10H3Z M14 3H21V10H14Z M3 14H10V21H3Z M14 14H21V21H14Z",
  snap: "M3 11a9 9 0 1 1 2 7 M3 4V11H10 M12 7V12L16 14",
  disk: "M3 6a9 3 0 1 0 18 0a9 3 0 1 0-18 0 M3 6V18a9 3 0 0 0 18 0V6 M3 12a9 3 0 0 0 18 0",
  node: "M3 3H21V10H3Z M3 14H21V21H3Z M6 6.5H7 M6 17.5H7",
  side: "M2 4H22V20H2Z M9 4V20",
  refresh: "M21 4V10H15 M3 20V14H9 M21 10A9 9 0 0 0 5 6 M3 14A9 9 0 0 0 19 18",
  folder: "M2 6V19H22V7H11L9 4H2Z",
  file: "M5 2H14L19 7V22H5Z M14 2V8H19 M9 13H15 M9 17H14",
  maximize: "M4 9V4H9 M15 4H20V9 M20 15V20H15 M9 20H4V15",
  dock: "M3 4H21V20H3Z M3 13H21",
  fold: "M5 9L12 16 19 9",
  unfold: "M5 16L12 9 19 16",
  terminal: "M4 6L10 12 4 18 M12 18H21",
  more: "M5 12h.1 M12 12h.1 M19 12h.1",
  add: "M12 5V19 M5 12H19",
  close: "M5 5L19 19 M19 5L5 19",
  check: "M4 12L10 18 20 6",
  search: "M17 10a7 7 0 1 1-14 0a7 7 0 0 1 14 0 M15 15L21 21",
  play: "M6 4L20 12 6 20Z",
  pause: "M8 5V19 M16 5V19",
  cpu: "M5 5H19V19H5Z M9 9H15V15H9Z M9 2V5 M15 2V5 M9 19V22 M15 19V22 M2 9H5 M19 9H22 M2 15H5 M19 15H22",
  memory: "M2 6H22V17H2Z M6 10V13 M10 10V13 M14 10V13 M18 10V13 M6 17V20 M12 17V20 M18 17V20",
  clock: "M21 12a9 9 0 1 1-18 0a9 9 0 0 1 18 0 M12 7V12L15 14",
  pencil: "M4 16L16 4Q18 2 20 4T20 8L8 20L3 21Z M14 6L18 10",
  copy: "M9 9H21V21H9Z M5 15H3V3H15V5",
  delete: "M3 6H21 M9 6V3H15V6 M6 6L7 21H17L18 6 M10 10V17 M14 10V17",
  info: "M21 12a9 9 0 1 1-18 0a9 9 0 0 1 18 0 M12 11V16 M12 7V7.3",
  keyboard: "M2 5H22V19H2Z M6 9H6.5 M10 9H10.5 M14 9H14.5 M18 9H18.5 M8 14H16",
  up: "M6 12L12 6 18 12 M12 6V19",
  down: "M6 12L12 18 18 12 M12 5V18",
  sort: "M8 9L12 5 16 9 M8 15L12 19 16 15",
}
