# Netz NÖ Smart Meter

[![HACS](https://img.shields.io/badge/HACS-Custom-41BDF5.svg)](https://www.hacs.xyz/)
[![Release](https://img.shields.io/github/v/release/phiilu/netz-noe-smartmeter)](https://github.com/phiilu/netz-noe-smartmeter/releases)
[![Tests](https://github.com/phiilu/netz-noe-smartmeter/actions/workflows/tests.yml/badge.svg?branch=main)](https://github.com/phiilu/netz-noe-smartmeter/actions/workflows/tests.yml)
[![Hassfest](https://github.com/phiilu/netz-noe-smartmeter/actions/workflows/hassfest.yml/badge.svg?branch=main)](https://github.com/phiilu/netz-noe-smartmeter/actions/workflows/hassfest.yml)
[![HACS Validate](https://github.com/phiilu/netz-noe-smartmeter/actions/workflows/hacs.yml/badge.svg?branch=main)](https://github.com/phiilu/netz-noe-smartmeter/actions/workflows/hacs.yml)
[![Coverage](https://codecov.io/gh/phiilu/netz-noe-smartmeter/graph/badge.svg?branch=main)](https://codecov.io/gh/phiilu/netz-noe-smartmeter)

**Unofficial** Home Assistant custom integration for reading smart meter data from the [Netz Niederösterreich](https://www.netz-noe.at) (Netz NÖ) customer portal.

> **Disclaimer:** This project is not affiliated with, endorsed by, or connected to EVN AG, Netz Niederösterreich GmbH, or any of their subsidiaries. All product names, trademarks, and registered trademarks are property of their respective owners. Use at your own risk.

<p align="center">
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/images/dashboard-dark.png">
  <img alt="Peak demand dashboard" src="docs/images/dashboard-light.png">
</picture>
</p>

## What it does

Reads your electricity consumption from the Netz NÖ smart meter portal and makes it available in Home Assistant — including the **Energy Dashboard**. Data is fetched every 6 hours (the portal updates once per day with ~24h delay).

## Features

- Daily, weekly, monthly, and yearly consumption sensors (kWh)
- Yearly sensor includes monthly breakdown and previous year comparison
- Monthly peak demand, the highest 15-minute demand the demand charge is billed on, as sensors, as an hourly demand statistic, and for any day or month through an action
- Energy community (EEG) share of the consumption for meters in an energy community, as sensors and as hourly statistics for the Energy Dashboard
- Backfill status diagnostic sensor with live progress details
- Manual refresh button to trigger an on-demand update
- Automatic import of 15-minute interval data as hourly statistics for the Energy Dashboard
- Backfill service to import all historical data back to meter installation
- Config flow with credential validation and reauth support
- Diagnostics for troubleshooting

## Requirements

- A Netz NÖ smart meter with portal access at [smartmeter.netz-noe.at](https://smartmeter.netz-noe.at)
- Your portal username and password from [smartmeter.netz-noe.at login](https://smartmeter.netz-noe.at/#/login?)
- Your Austrian meter ID (Zaehlpunkt), 33 characters starting with `AT` (found on your invoice or in the portal)

## Installation

### HACS (recommended)

1. Open **HACS -> Integrations**
2. Search for "Netz NÖ Smart Meter" and install it
3. Restart Home Assistant
4. If it is not listed yet, add this repository as a custom repository using the button below

[![Install with HACS](https://my.home-assistant.io/badges/hacs_repository.svg)](https://my.home-assistant.io/redirect/hacs_repository/?owner=phiilu&repository=netz-noe-smartmeter&category=integration)

### Manual

1. Copy the `custom_components/netz_noe_smartmeter` folder into your Home Assistant `custom_components` directory
2. Restart Home Assistant

## Configuration

1. Go to **Settings > Devices & Services > Add Integration**
2. Search for "Netz NÖ Smart Meter"
3. Enter your portal credentials and meter ID

## Sensors

| Sensor | Description |
|--------|-------------|
| Daily consumption | Total of the newest published day, normally yesterday |
| Weekly consumption | The week (Mon–Sun) containing the newest published day |
| Monthly consumption | The month containing the newest published day |
| Yearly consumption | The year containing the newest published day (with monthly breakdown as attributes) |
| Monthly peak demand | Highest 15-minute demand (kW) of the month containing the newest published day |
| Monthly peak demand time | Start of the 15-minute slot with that peak |
| Last updated | Timestamp of the newest data point |
| Backfill status | Backfill progress/result (diagnostic) |

The portal publishes a day only after it has ended, so the newest data is always from the previous day. The period sensors follow that day: on a Monday the weekly sensor still shows the completed week, on the 1st the monthly sensor still shows the completed month, and they move on the day after. The consumption sensors use state class `total` with `last_reset` at the start of their period, so their long-term statistics add every period exactly once. For the Energy Dashboard, use the imported statistic described below, which has the real hourly timestamps.

### Energy community (EEG)

If your meter is part of an energy community (Erneuerbare-Energie-Gemeinschaft), the integration adds two sensors per period (daily, weekly, monthly, yearly) on the first update that has community data. Meters outside an energy community don't get them.

| Sensor | Description |
|--------|-------------|
| Energy community share | The part of the consumption covered by the energy community (Eigendeckung) |
| Remaining grid consumption | The rest, supplied by your electricity supplier (Restnetzbezug). Disabled by default |

Both add up to the consumption sensor of the same period. If the meter is in more than one energy community, the share is the total over all of them.

Netz NÖ publishes the community share later than the consumption. Until it has published the share of the newest day, the daily sensors show the day before, and the weekly, monthly and yearly sensors stay on the completed period when the newest day starts a new one.

These sensors don't belong in the Energy Dashboard. They only change once a day, and the share is already part of the meter's consumption statistic. For the Energy Dashboard, use the hourly statistics below.

#### Energy Dashboard

For a meter in an energy community, the integration also imports the split as two hourly statistics, named after the integration entry:

- `<entry title> Eigendeckung`, the energy community share
- `<entry title> Restnetzbezug`, the remaining grid consumption

Under **Settings > Dashboards > Energy**, add both as grid consumption instead of the meter's statistic, not in addition to it, because together they are the meter's consumption. The dashboard then stacks them per hour, like the portal does.

The import starts with the newest day that has a split and catches up to five days it missed, for example while Home Assistant was off. To import the history, run the backfill action below with `statistic: energy_community`.

## Peak demand

From 2027 Austrian grid operators bill part of the grid fee on the highest 15-minute demand of each month ([SNE-G-V, BGBl. II Nr. 299/2026](https://www.ris.bka.gv.at/Dokumente/BgblAuth/BGBLA_2026_II_299/BGBLA_2026_II_299.pdf)). Netz NÖ has not announced when it switches. The integration takes that demand from the portal's 15-minute data, which reports it per slot.

- **This month:** the Monthly peak demand and Monthly peak demand time sensors. Like the consumption sensors they follow the newest published day, so on the 1st they still show the completed month. While the portal fails to deliver the 15-minute data they keep their last value, as long as the newest published day is in its month.
- **Any day, month or year:** the statistic `<entry title> Leistung` (`netz_noe_smartmeter:<meter id lowercased>_demand`) has the mean, lowest and highest 15-minute demand of every hour, and Home Assistant works out the maximum of any day, month or year from it. It is imported with every update, from the start of the month on, and catches up after an outage of up to 92 days; run the backfill action below with `statistic: demand` to import the history.
- **The exact slot of a past peak:** the `netz_noe_smartmeter.get_peak_demand` action.

A bar chart of the monthly peaks, as a statistics graph card:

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

The peak of each month of a year, for example for the transition rule that bills existing connections on the mean of the two highest monthly peaks of 2026:

```yaml
action: netz_noe_smartmeter.get_peak_demand
data:
  start: "2026-01-01"
  end: "2026-12-31"
  period: month  # or day
response_variable: result
```

`result.peaks` lists each month with a peak: `period` (its first day), `demand` (kW) and `time` (start of the 15-minute slot, local time). Months are always whole, also when `start` or `end` falls within one. `{{ (result.peaks | map(attribute='demand') | sort(reverse=true))[:2] | average }}` is the mean of the two highest. A call covers at most 366 days and reads the 15-minute data from the portal, which takes about a minute for a year.

Automations that only need the values, not the slots, can read the statistic instead, without asking the portal:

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

The values are what the meter measured, not what you are billed for: the regulation bills at least 2 kW, and prices the demand up to and above 10 kW differently.

**Energy communities:** the peak is the total consumption, including the community share. That is an assumption; the regulation only lowers the demand charge for local energy communities (Nahebereich), and it is not clear yet how Netz NÖ bills it. If you are in an energy community and your bill or the portal shows a different peak, please say so in [#45](https://github.com/phiilu/netz-noe-smartmeter/issues/45).

More examples, with screenshots: [Recipes](docs/recipes.md).

## Button

| Button | Description |
|--------|-------------|
| Refresh data | Triggers an immediate coordinator refresh |

## Energy Dashboard

The integration automatically imports 15-minute interval data as hourly statistics. This powers the Home Assistant Energy Dashboard without needing a local meter reader. To add it, go to **Settings > Dashboards > Energy** and select the meter's statistic (`netz_noe_smartmeter:<meter id lowercased>`, or `netz_noe_smartmeter:grid_consumption` for a meter set up before 0.2.0) under Grid consumption, or under Return to grid for a feed-in meter. Each configured meter gets its own statistic, named after the integration entry (rename the entry, e.g. to "Bezug" or "Einspeisung", to tell them apart).

**Upgrading from 0.1.x:** older versions wrote all meters into one shared `netz_noe_smartmeter:grid_consumption` statistic. One meter keeps that statistic, so a single-meter setup needs no changes: history and Energy Dashboard selection stay as they are. Every other meter gets its own statistic. Since the shared one mixed their data, run the backfill action below once per meter.

If you would rather have the new statistic ID for that meter too: remove its entry, add it again, run the backfill action, reselect the statistic in the Energy Dashboard, and delete the old one under **Developer Tools > Statistics**, where it is listed as no longer provided.

See [Recipes](docs/recipes.md#energy-dashboard) for a screenshot.

## Backfill historical data

To import historical data, call the `netz_noe_smartmeter.backfill_statistics` service from **Developer Tools > Services**:

```yaml
action: netz_noe_smartmeter.backfill_statistics
data:
  start_year: 2023  # optional, auto-detects if omitted
  statistic: consumption  # optional: consumption (default), demand or energy_community
```

Each run rebuilds one statistic and leaves the others as they are. Consumption and demand fetch all available raw data in 30-day chunks, which may take a while depending on how many years of data are available.

With `statistic: energy_community` it backfills the two energy community statistics. `start_year` then only limits how far back it looks. The portal only has the 15-minute split per day, so this takes one request per day in the energy community, about 20 minutes per year. The older `energy_community: true` does the same.

## Disclaimer

This integration accesses the publicly available smart meter portal at smartmeter.netz-noe.at using your own credentials. It is provided as-is without any warranty. The author is not responsible for any issues arising from its use, including but not limited to account restrictions or data inaccuracies.

## License

[MIT](LICENSE)
