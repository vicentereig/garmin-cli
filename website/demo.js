const tabs = [...document.querySelectorAll('[role="tab"]')];

function selectTab(active) {
  for (const tab of tabs) {
    const selected = tab === active;
    tab.tabIndex = selected ? 0 : -1;
    tab.setAttribute("aria-selected", selected);
    document.getElementById(tab.getAttribute("aria-controls")).hidden = !selected;
  }
  active.focus();
}

const stacked = matchMedia("(max-width: 56rem)");
const tablist = document.querySelector('[role="tablist"]');
function setOrientation() {
  tablist.setAttribute("aria-orientation", stacked.matches ? "vertical" : "horizontal");
}
setOrientation();
stacked.addEventListener("change", setOrientation);

tabs.forEach((tab, index) => {
  tab.addEventListener("click", () => selectTab(tab));
  tab.addEventListener("keydown", event => {
    const key = stacked.matches && event.key === "ArrowDown" ? "ArrowRight"
      : stacked.matches && event.key === "ArrowUp" ? "ArrowLeft" : event.key;
    const next = {
      ArrowRight: (index + 1) % tabs.length,
      ArrowLeft: (index + tabs.length - 1) % tabs.length,
      Home: 0,
      End: tabs.length - 1,
    }[key];
    if (next === undefined) return;
    event.preventDefault();
    selectTab(tabs[next]);
  });
});
tablist.hidden = false;

for (const command of document.querySelectorAll(".command")) {
  const button = document.createElement("button");
  const code = command.querySelector("code");
  button.textContent = "Copy";
  button.setAttribute("aria-label", "Copy " + code.textContent);
  command.append(button);
  let timer;
  button.addEventListener("click", async () => {
    const status = document.querySelector('[role="status"]');
    try {
      await navigator.clipboard.writeText(code.textContent);
      button.textContent = "Copied";
      status.textContent = "Copied " + code.textContent;
    } catch {
      const selection = window.getSelection();
      selection.selectAllChildren(code);
      button.textContent = "Ctrl+C";
      if (/Mac|iPhone|iPad/.test(navigator.platform)) button.textContent = "⌘C";
      status.textContent = "Command selected. Use your device’s copy shortcut.";
    }
    clearTimeout(timer);
    timer = setTimeout(() => { button.textContent = "Copy"; }, 2200);
  });
}

// Render the CLI columns as real tables so they remain readable at narrow widths.
function printRows(id, columns, rows) {
  const table = document.createElement("table");
  const header = table.createTHead().insertRow();
  for (const name of columns) {
    const cell = document.createElement("th");
    cell.scope = "col";
    cell.textContent = name;
    header.append(cell);
  }
  const body = table.createTBody();
  for (const values of rows) {
    const row = body.insertRow();
    values.forEach((value, i) => {
      const cell = row.insertCell();
      cell.textContent = value;
      cell.dataset.column = columns[i];
    });
  }
  document.querySelector("#" + id + " .readout").append(table);
  return body;
}

const weekdays = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
function drawBars(id, values, format) {
  const max = Math.max(...values);
  const bars = document.querySelector("#" + id + " .bars");
  bars.innerHTML = values.map((value, i) => `
    <div class="${value === max ? "peak" : ""}">
      <span>${format(value)}</span>
      <i style="height:${value / max * 78}%; animation-delay:${i * 35}ms"></i>
      <b>${weekdays[i]}</b>
    </div>`).join("");
}

const duration = minutes => Math.floor(minutes / 60) + "h" + String(minutes % 60).padStart(2, "0") + "m";
const weekDate = i => "2025-06-" + (23 + i);
// Deep, light and REM sleep in minutes, followed by the nightly score.
const sleep = [
  [64, 246, 80, 72], [85, 285, 95, 85], [56, 224, 75, 65],
  [75, 275, 90, 81], [94, 290, 106, 88], [95, 310, 120, 94], [82, 270, 98, 84],
];
const totals = sleep.map(([deep, light, rem]) => deep + light + rem);
drawBars("sleep", totals, value => duration(value).replace("h", ":").slice(0, -1));
printRows("sleep", ["Date", "Total", "Deep", "Light", "REM", "Score"],
  sleep.map(([deep, light, rem, score], i) => [
    weekDate(i), duration(totals[i]), duration(deep), duration(light), duration(rem), score,
  ]).reverse());

const steps = [7200, 10300, 9100, 5400, 15400, 12500, 8700];
drawBars("steps", steps, value => value / 1000 + "k");
const stepRows = steps.map((value, i) => [
  weekDate(i), value, 10000, Math.floor(value / 100) + "%", (value * .00076).toFixed(2) + " km",
]).reverse();
stepRows.push(["Average", 9800, 10000, "98%", ""]);
printRows("steps", ["Date", "Steps", "Goal", "%", "Distance"], stepRows);

printRows("ride", ["ID", "Date", "Type", "Distance", "Duration", "HR"], [
  [4242, weekDate(6), "cycling", "32.40 km", "1:36:08", 142],
  [4241, weekDate(4), "walking", "9.30 km", "1:42:11", 103],
  [4240, weekDate(2), "running", "5.20 km", "28:45", 154],
]);

// Keep local calendar dates across time-zone and daylight-saving changes.
const today = new Date();
const loads = [
  [160, 200], [185, 198], [154, 196], [216, 198], [234, 202], [201, 202], [252, 208],
  [271, 214], [232, 216], [198, 215], [242, 219], [306, 230], [262, 234], [288, 240],
].map(([acute, chronic], i) => {
  const date = new Date(today.getFullYear(), today.getMonth(), today.getDate() - 13 + i);
  const iso = [date.getFullYear(), date.getMonth() + 1, date.getDate()]
    .map(n => String(n).padStart(2, "0")).join("-");
  return { iso, acute, chronic, status: i < 6 ? "maintaining" : "productive" };
});

const loadRows = printRows("training", ["Date", "Status", "Acute", "Chronic", "Ratio"],
  loads.map(d => [d.iso, d.status, d.acute, d.chronic, (d.acute / d.chronic).toFixed(2)]).reverse());
const x = i => 36 + i * 29;
const y = value => 150 - (value - 140) * .75;
const points = key => loads.map((d, i) => x(i) + "," + y(d[key])).join(" ");
const plot = document.querySelector(".loads");
plot.innerHTML = [160, 230, 300].map(value =>
  `<text x="0" y="${y(value) + 5}">${value}</text>
   <path d="M36 ${y(value)}H413" stroke="var(--rule)" />`).join("") + `
  <polyline points="${points("acute")}" stroke="var(--blue)"/>
  <polyline points="${points("chronic")}" stroke="currentColor" stroke-dasharray="6 6"/>
  <g>
    <path d="M0 10V150" stroke="currentColor" stroke-dasharray="2 3"/>
    <circle r="6" fill="var(--cyan)" stroke="currentColor"/>
    <circle r="5" fill="currentColor"/>
  </g>`;

const slider = document.querySelector("#day");
function showDay() {
  const i = slider.valueAsNumber;
  const { iso, acute, chronic } = loads[i];
  const marker = plot.querySelector("g");
  marker.setAttribute("transform", "translate(" + x(i) + " 0)");
  marker.children[1].setAttribute("cy", y(acute));
  marker.children[2].setAttribute("cy", y(chronic));
  for (const row of loadRows.rows) {
    row.classList.toggle("current", row.cells[0].textContent === iso);
  }
  const readout = loadRows.closest(".readout");
  if (readout.scrollHeight > readout.clientHeight) {
    const current = loadRows.querySelector(".current");
    readout.scrollTop += current.getBoundingClientRect().top - readout.getBoundingClientRect().top;
  }
  const label = `${iso} · Acute ${acute} · Chronic ${chronic}`;
  document.querySelector("#training output").value = label;
  slider.setAttribute("aria-valuetext", label);
}
slider.addEventListener("input", showDay);
showDay();

const calendar = document.querySelector(".calendar");
const gps = [1, 7, 13, 15, 21, 25, 27, 29];
const indoor = [4, 9, 17, 22];
calendar.innerHTML = ["Week", ...weekdays].map(day => `<b>${day}</b>`).join("");
for (let week = 22; week <= 27; week++) {
  calendar.insertAdjacentHTML("beforeend", `<b>W${week}</b>`);
  for (let i = 0; i < 7; i++) {
    const day = (week - 22) * 7 + i - 5;
    const type = gps.includes(day) ? "gps" : indoor.includes(day) ? "indoor" : "";
    const label = type === "gps" ? "activity with GPS" : type ? "activity" : "";
    if (!type) {
      const blank = document.createElement("span");
      if (day > 0 && day <= 30) blank.textContent = day;
      calendar.append(blank);
      continue;
    }
    const button = document.createElement("button");
    button.className = type;
    button.textContent = day;
    button.setAttribute("aria-label", `June ${day}, ${label}`);
    button.setAttribute("aria-pressed", "false");
    calendar.append(button);
    button.addEventListener("click", () => {
      calendar.querySelector('[aria-pressed="true"]')?.setAttribute("aria-pressed", "false");
      button.setAttribute("aria-pressed", "true");
      const track = type === "gps"
        ? `track_points/2025-06-${String(day).padStart(2, "0")}.parquet`
        : "No GPS track for this activity";
      document.querySelector("#files").value =
        `June ${day}\nactivities/2025-W${week}.parquet\n${track}`;
    });
    if (day === 29) button.click();
  }
}
