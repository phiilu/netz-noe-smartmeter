# Netz NÖ Smart Meter

![Installs](https://img.shields.io/badge/dynamic/json?color=41BDF5&logo=home-assistant&label=Installations&cacheSeconds=15600&url=https://analytics.home-assistant.io/custom_integrations.json&query=$.netz_noe_smartmeter.total)
[![Release](https://img.shields.io/github/v/release/phiilu/netz-noe-smartmeter)](https://github.com/phiilu/netz-noe-smartmeter/releases)
[![Tests](https://github.com/phiilu/netz-noe-smartmeter/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/phiilu/netz-noe-smartmeter/actions/workflows/tests.yml)

**Unofficial** Home Assistant integration for the [Netz Niederösterreich](https://www.netz-noe.at) smart meter portal. Not affiliated with or endorsed by EVN AG or Netz Niederösterreich GmbH.

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/dashboard-dark.png">
  <img alt="Peak demand dashboard" src="docs/images/dashboard-light.png">
</picture>
</p>

Fetches your consumption every 6 hours. The portal publishes a day after it ends, so the newest data is yesterday's.

## Features

- Daily, weekly, monthly and yearly consumption
- Hourly statistics for the Energy dashboard, backfilled with everything the portal has, about three years
- Monthly peak demand (Leistungsspitze) as sensors, a statistic and an action
- Energy community (EEG) share, for meters in one
- Refresh button, diagnostics, reauth

## Install

Needs Home Assistant 2025.12 or later. From 2026.11 it's in the Marketplace:

[![Open in the Marketplace](https://my.home-assistant.io/badges/marketplace_repository.svg)](https://my.home-assistant.io/redirect/marketplace_repository/?owner=phiilu&repository=netz-noe-smartmeter&category=integration)

Before 2026.11, search for "Netz NÖ Smart Meter" in HACS. Install it, then restart Home Assistant.

**Manual:** unzip `netz_noe_smartmeter.zip` from the [latest release](https://github.com/phiilu/netz-noe-smartmeter/releases) into `custom_components/netz_noe_smartmeter` and restart.

## Set up

[![Add the integration](https://my.home-assistant.io/badges/config_flow_start.svg)](https://my.home-assistant.io/redirect/config_flow_start/?domain=netz_noe_smartmeter)

| Field | What to enter |
| :--- | :--- |
| **Username**, **Password** | Your [smartmeter.netz-noe.at](https://smartmeter.netz-noe.at) login |
| **Meter ID (Zählpunkt)** | 33 characters starting with `AT`, on your invoice or in the portal |

Add one entry per meter.

## Sensors

| Sensor | Shows |
|--------|-------|
| Daily consumption | The newest published day, normally yesterday |
| Weekly, monthly, yearly consumption | The week (Mon–Sun), month or year of that day; yearly has the months as attributes |
| Monthly peak demand | Highest 15-minute demand (kW) of that month |
| Monthly peak demand time | Start of that 15-minute slot |
| Last updated | The newest data point |
| Backfill status | Backfill progress (diagnostic) |

The **Refresh data** button fetches now. On a Monday the weekly sensor still shows last week, on the 1st the monthly sensor last month. For the Energy dashboard use the statistic, not these sensors.

## Energy dashboard

**Settings > Dashboards > Energy > Grid consumption** (or Return to grid for a feed-in meter): pick the meter's statistic, named after the integration entry. Then run the [backfill](#backfill) once. [Screenshot](docs/recipes.md#energy-dashboard).

**Set up before 0.2.0?** All meters shared `netz_noe_smartmeter:grid_consumption`. One meter keeps it, so a single meter needs nothing. With several meters, delete it under **Developer Tools > Statistics**, so that no hours of the other meters stay in it, then run the backfill once per meter. To move the one that kept it to its own statistic: remove and re-add the entry, backfill, reselect it in the Energy dashboard, and delete the old statistic under **Developer Tools > Statistics**.

## Energy community (EEG)

Meters in an energy community get two more sensors per period, from the first update with community data:

| Sensor | Shows |
|--------|-------|
| Energy community share | Covered by the community (Eigendeckung) |
| Remaining grid consumption | The rest (Restnetzbezug), disabled by default |

Together they are the consumption; with several communities the share is their total. Netz NÖ publishes the share later than the consumption, so these sensors can stay a day behind.

For the Energy dashboard, add the statistics `<entry title> Eigendeckung` and `<entry title> Restnetzbezug` as grid consumption **instead of** the meter's statistic. Backfill them with `statistic: energy_community`. That also fills `Restnetzbezug` for the time before the meter joined from the consumption statistic, so the Energy dashboard has one continuous history. Run the consumption backfill first. The last five days are left out, because their split can still arrive; a later run adds them.

## Peak demand

From 2027 part of the grid fee is billed on each month's highest 15-minute demand ([SNE-G-V, BGBl. II Nr. 299/2026](https://www.ris.bka.gv.at/Dokumente/BgblAuth/BGBLA_2026_II_299/BGBLA_2026_II_299.pdf)). Netz NÖ hasn't said when it starts.

- **This month:** the Monthly peak demand sensors.
- **Any day, month or year:** the statistic `<entry title> Leistung` (`netz_noe_smartmeter:<meter id lowercased>_demand`). Backfill it with `statistic: demand`.
- **The exact slot:** the `get_peak_demand` action.

> Times are the start of the 15-minute slot. The portal and its CSV export label a slot by its end, so they show the same peak 15 minutes later.

Monthly peaks as a chart:

```yaml
type: statistics-graph
title: Monthly peak demand
chart_type: bar
period: month
days_to_show: 365
stat_types:
  - max
entities:
  - netz_noe_smartmeter:<meter id lowercased>_demand
```

Each month of 2026, for example for the transition rule (mean of the two highest monthly peaks):

```yaml
action: netz_noe_smartmeter.get_peak_demand
data:
  start: "2026-01-01"
  end: "2026-12-31"
  period: month  # or day
response_variable: result
```

`result.peaks` has `period`, `demand` (kW) and `time` (slot start) for each month. The mean of the two highest is `{{ (result.peaks | map(attribute='demand') | sort(reverse=true))[:2] | average }}`. At most 366 days per call, about a minute per year.

Only the values, without asking the portal:

```yaml
action: recorder.get_statistics
data:
  statistic_ids:
    - netz_noe_smartmeter:<meter id lowercased>_demand
  start_time: "2026-01-01 00:00:00"
  end_time: "2027-01-01 00:00:00"
  period: month
  types:
    - max
response_variable: result
```

These are measured, not billed: billing has a 2 kW minimum and prices above 10 kW differently. In an energy community the peak includes the community share; if your bill shows something else, say so in [#45](https://github.com/phiilu/netz-noe-smartmeter/issues/45).

More, with screenshots: [Recipes](docs/recipes.md).

## Backfill

```yaml
action: netz_noe_smartmeter.backfill_statistics
data:
  start_year: 2023  # optional, auto-detects if omitted
  statistic: consumption  # optional: consumption (default), demand or energy_community
```

Fills one statistic with everything the portal has, about the last three years. Older hours stay as they are. To start over, delete the statistic under **Developer Tools > Statistics** first. `energy_community` makes one request per day, about 20 minutes per year.

## When something is off

| Problem | Why, or what to do |
| :--- | :--- |
| Today is empty | The portal publishes a day after it ends. |
| The Energy dashboard has no history | Run the [backfill](#backfill). |
| The Energy dashboard shows no costs | Home Assistant 2026.12 takes no fixed price for an imported statistic. |
| Setup says invalid username or password | Check you can log in at [smartmeter.netz-noe.at](https://smartmeter.netz-noe.at) with them. |
| Anything else | Open an [issue](https://github.com/phiilu/netz-noe-smartmeter/issues) with the integration's diagnostics (**⋮ > Download diagnostics**). They leave out your login and meter ID. |

## Disclaimer

Uses the portal with your own credentials. Provided as is, without warranty.

## License

[MIT](LICENSE)
